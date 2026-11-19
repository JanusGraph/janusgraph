// Copyright 2024 JanusGraph Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.janusgraph.diskstorage.es.rest;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.Sets;
import org.apache.http.HttpEntity;
import org.apache.http.StatusLine;
import org.apache.http.entity.ContentType;
import org.apache.http.entity.StringEntity;
import org.apache.http.util.EntityUtils;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.RestClient;
import org.janusgraph.diskstorage.es.ElasticSearchBulkFailureException;
import org.janusgraph.diskstorage.es.ElasticSearchMutation;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LongSummaryStatistics;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
public class RestClientRetryTest {
    @Mock
    private RestClient restClientMock;

    @Mock
    private ResponseException responseException;

    @Mock
    private Response response;

    @Mock
    private StatusLine statusLine;

    @Captor
    private ArgumentCaptor<Request> requestCaptor;

    RestElasticSearchClient createClient(int retryAttemptLimit, Set<Integer> retryErrorCodes) throws IOException {
        //Just throw an exception when there's an attempt to look up the ES version during instantiation
        when(restClientMock.performRequest(any())).thenThrow(new IOException());

        RestElasticSearchClient clientUnderTest = new RestElasticSearchClient(restClientMock, 0, false,
            retryAttemptLimit, retryErrorCodes, 0, 0, 100_000_000);
        //There's an initial query to get the ES version we need to accommodate, and then reset for the actual test
        Mockito.reset(restClientMock);
        return clientUnderTest;
    }

    //A status which is reattempted says that the request may pass, not that the index has no mapping: what asked
    //for the mapping fails with it, rather than taking the mapping for missing
    @Test
    public void testGetMappingFailsWithAStatusWhichIsReattempted() throws IOException {
        when(statusLine.getStatusCode()).thenReturn(503);
        when(response.getStatusLine()).thenReturn(statusLine);
        when(responseException.getResponse()).thenReturn(response);
        try (RestElasticSearchClient restClientUnderTest = createClient(0, Sets.newHashSet(503))) {
            when(restClientMock.performRequest(any())).thenThrow(responseException);
            Assertions.assertSame(responseException, Assertions.assertThrows(ResponseException.class,
                () -> restClientUnderTest.getMapping("some_index", "some_type")));
        }
    }

    //Any other status is the answer that there is no mapping to read, as that of an index which doesn't exist
    @Test
    public void testGetMappingAnsweredWithAnotherStatusIsNoMapping() throws IOException {
        when(statusLine.getStatusCode()).thenReturn(404);
        when(response.getStatusLine()).thenReturn(statusLine);
        when(responseException.getResponse()).thenReturn(response);
        try (RestElasticSearchClient restClientUnderTest = createClient(0, Sets.newHashSet(503))) {
            when(restClientMock.performRequest(any())).thenThrow(responseException);
            Assertions.assertNull(restClientUnderTest.getMapping("some_index", "some_type"));
        }
    }

    @Test
    public void testRetryOfIndividuallyFailedBulkItems() throws IOException {
        ObjectMapper mapper = new ObjectMapper();
        int retryErrorCode = 429;
        //A bulk response will still return a success despite an underlying item having an error
        when(statusLine.getStatusCode()).thenReturn(200);

        //The initial bulk request will have one element that failed in its response
        RestBulkResponse.RestBulkItemResponse initialRequestFailedItem = new RestBulkResponse.RestBulkItemResponse();
        initialRequestFailedItem.setError("An Error");
        initialRequestFailedItem.setStatus(retryErrorCode);
        RestBulkResponse initialBulkResponse = new RestBulkResponse();
        initialBulkResponse.setItems(
            Stream.of(
                Collections.singletonMap("index", new RestBulkResponse.RestBulkItemResponse()),
                Collections.singletonMap("index", initialRequestFailedItem),
                Collections.singletonMap("index", new RestBulkResponse.RestBulkItemResponse())
            ).collect(Collectors.toList())
        );
        HttpEntity initialHttpEntityMock = mock(HttpEntity.class);
        when(initialHttpEntityMock.getContent()).thenReturn(new ByteArrayInputStream(
            mapper.writeValueAsBytes(initialBulkResponse)));
        Response initialResponseMock = mock(Response.class);
        when(initialResponseMock.getEntity()).thenReturn(initialHttpEntityMock);
        when(initialResponseMock.getStatusLine()).thenReturn(statusLine);

        //The retry should then only have a single item that succeeded
        RestBulkResponse retriedBulkResponse = new RestBulkResponse();
        retriedBulkResponse.setItems(
            Collections.singletonList(Collections.singletonMap("index", new RestBulkResponse.RestBulkItemResponse())));
        HttpEntity retriedHttpEntityMock = mock(HttpEntity.class);
        when(retriedHttpEntityMock.getContent()).thenReturn(new ByteArrayInputStream(
            mapper.writeValueAsBytes(retriedBulkResponse)));
        Response retriedResponseMock = mock(Response.class);
        when(retriedResponseMock.getEntity()).thenReturn(retriedHttpEntityMock);
        when(retriedResponseMock.getStatusLine()).thenReturn(statusLine);

        try (RestElasticSearchClient restClientUnderTest = createClient(1, Sets.newHashSet(retryErrorCode))) {
            //prime the restClientMock again after it's reset after creation
            when(restClientMock.performRequest(any())).thenReturn(initialResponseMock).thenReturn(retriedResponseMock);
            restClientUnderTest.bulkRequest(Arrays.asList(
                ElasticSearchMutation.createDeleteRequest("some_index", "some_type", "some_doc_id1"),
                ElasticSearchMutation.createDeleteRequest("some_index", "some_type", "some_doc_id2"),
                ElasticSearchMutation.createDeleteRequest("some_index", "some_type", "some_doc_id3")
            ), null);
            //Verify that despite only calling bulkRequest once, we had 2 calls to the underlying rest client's
            //perform request (due to the retried failure)
            verify(restClientMock, times(2)).performRequest(requestCaptor.capture());
            //The reattempt sends the failed item alone
            final String reattempt = EntityUtils.toString(requestCaptor.getAllValues().get(1).getEntity());
            Assertions.assertTrue(reattempt.contains("some_doc_id2"), reattempt);
            Assertions.assertFalse(reattempt.contains("some_doc_id1") || reattempt.contains("some_doc_id3"), reattempt);
        }
    }

    @Test
    public void testFailedBulkItemsRetainTheirStatusCodes() throws IOException {
        ObjectMapper mapper = new ObjectMapper();
        //A bulk response returns a success despite underlying items having failed
        when(statusLine.getStatusCode()).thenReturn(200);

        RestBulkResponse.RestBulkItemResponse rejectedItem = new RestBulkResponse.RestBulkItemResponse();
        rejectedItem.setError("es_rejected_execution_exception");
        rejectedItem.setStatus(429);
        RestBulkResponse.RestBulkItemResponse unmappedItem = new RestBulkResponse.RestBulkItemResponse();
        unmappedItem.setError("mapper_parsing_exception");
        unmappedItem.setStatus(400);
        RestBulkResponse bulkResponse = new RestBulkResponse();
        bulkResponse.setItems(
            Stream.of(
                Collections.singletonMap("index", rejectedItem),
                Collections.singletonMap("index", unmappedItem)
            ).collect(Collectors.toList())
        );
        HttpEntity httpEntityMock = mock(HttpEntity.class);
        when(httpEntityMock.getContent()).thenReturn(new ByteArrayInputStream(mapper.writeValueAsBytes(bulkResponse)));
        Response responseMock = mock(Response.class);
        when(responseMock.getEntity()).thenReturn(httpEntityMock);
        when(responseMock.getStatusLine()).thenReturn(statusLine);

        //No retries are configured, so the item failures are reported immediately
        try (RestElasticSearchClient restClientUnderTest = createClient(0, Collections.emptySet())) {
            when(restClientMock.performRequest(any())).thenReturn(responseMock);
            restClientUnderTest.bulkRequest(Arrays.asList(
                ElasticSearchMutation.createDeleteRequest("some_index", "some_type", "some_doc_id1"),
                ElasticSearchMutation.createDeleteRequest("some_index", "some_type", "some_doc_id2")
            ), null);
            Assertions.fail("Should have thrown for the failed bulk items");
        } catch (ElasticSearchBulkFailureException e) {
            Assertions.assertEquals(Sets.newHashSet(429, 400), e.getFailedItemStatusCodes());
        }
    }

    @Test
    public void testRetryOnConfiguredErrorStatus() throws IOException {
        Integer retryCode = 429;
        int expectedNumberOfRequestAttempts = 2;
        doReturn(retryCode).when(statusLine).getStatusCode();
        doReturn(statusLine).when(response).getStatusLine();
        doReturn(response).when(responseException).getResponse();
        //Just throw an expected exception the second time to confirm the retry occurred
        //rather than mock out a parsable response
        IOException expectedFinalException = new IOException("Expected");

        try (RestElasticSearchClient restClientUnderTest = createClient(expectedNumberOfRequestAttempts - 1,
            Sets.newHashSet(retryCode))) {
            //prime the restClientMock again after it's reset after creation
            when(restClientMock.performRequest(any()))
                .thenThrow(responseException)
                .thenThrow(expectedFinalException);
            restClientUnderTest.bulkRequest(Collections.singletonList(
                ElasticSearchMutation.createDeleteRequest("some_index", "some_type", "some_doc_id")),
                null);
            Assertions.fail("Should have thrown the expected exception after retry");
        } catch (Exception actualException) {
            Assertions.assertSame(expectedFinalException, actualException);
        }
        verify(restClientMock, times(expectedNumberOfRequestAttempts)).performRequest(requestCaptor.capture());
    }

    //Elasticsearch 9.5.4 fails a search which ran out of its time with status 429, which retry-error-codes lists by
    //default, but reattempting it would run it as long again
    @Test
    public void testSearchWhichRanOutOfTimeIsNotRetried() throws IOException {
        doReturn(429).when(statusLine).getStatusCode();
        doReturn(statusLine).when(response).getStatusLine();
        doReturn(new StringEntity("{\"error\":{\"root_cause\":[{\"type\":\"search_timeout_exception\",\"reason\":"
            + "\"Time exceeded\"}],\"type\":\"search_phase_execution_exception\",\"reason\":\"all shards failed\"},"
            + "\"status\":429}", ContentType.APPLICATION_JSON)).when(response).getEntity();
        doReturn(response).when(responseException).getResponse();

        try (RestElasticSearchClient restClientUnderTest = createClient(3, Sets.newHashSet(429))) {
            when(restClientMock.performRequest(any())).thenThrow(responseException);
            Assertions.assertSame(responseException, Assertions.assertThrows(ResponseException.class,
                () -> restClientUnderTest.search("some_index", new HashMap<>(), false)));
        }
        verify(restClientMock, times(1)).performRequest(any());
    }

    @Test
    public void testRetriesExhaustedReturnsLastRetryException() throws IOException {
        Integer retryCode = 429;
        int expectedNumberOfRequestAttempts = 2;
        doReturn(retryCode).when(statusLine).getStatusCode();
        doReturn(statusLine).when(response).getStatusLine();
        doReturn(response).when(responseException).getResponse();
        ResponseException initialRetryException = mock(ResponseException.class);
        doReturn(response).when(initialRetryException).getResponse();

        try (RestElasticSearchClient restClientUnderTest = createClient(expectedNumberOfRequestAttempts - 1,
            Sets.newHashSet(retryCode))) {
            //prime the restClientMock again after it's reset after creation
            when(restClientMock.performRequest(any()))
                //first throw a different retry exception instance, then make sure it's the latter one
                //that was retained and then thrown
                .thenThrow(initialRetryException)
                .thenThrow(responseException);


            restClientUnderTest.bulkRequest(Collections.singletonList(
                    ElasticSearchMutation.createDeleteRequest("some_index", "some_type", "some_doc_id")),
                null);
            Assertions.fail("Should have thrown the expected exception after retry");
        } catch (Exception e) {
            Assertions.assertSame(responseException, e);
        }
        verify(restClientMock, times(expectedNumberOfRequestAttempts)).performRequest(requestCaptor.capture());
    }

    @Test
    public void testNonRetryErrorCodeException() throws IOException {
        doReturn(503).when(statusLine).getStatusCode();
        doReturn(statusLine).when(response).getStatusLine();
        doReturn(response).when(responseException).getResponse();
        try (RestElasticSearchClient restClientUnderTest = createClient(0,
            //Other retry error code is configured
            Sets.newHashSet(429))) {
            //prime the restClientMock again after it's reset after creation
            when(restClientMock.performRequest(any()))
                .thenThrow(responseException);
            restClientUnderTest.bulkRequest(Collections.singletonList(
                    ElasticSearchMutation.createDeleteRequest("some_index", "some_type", "some_doc_id")),
                null);
            Assertions.fail("Should have thrown the expected exception");
        } catch (Exception e) {
            Assertions.assertSame(responseException, e);
        }
        verify(restClientMock, times(1)).performRequest(requestCaptor.capture());
    }

    @Test
    public void testNonResponseExceptionErrorThrown() throws IOException {
        IOException differentExceptionType = new IOException();
        when(restClientMock.performRequest(any()))
            .thenThrow(differentExceptionType);
        try (RestElasticSearchClient restClientUnderTest = createClient(0, Collections.emptySet())) {
            restClientUnderTest.bulkRequest(Collections.singletonList(
                    ElasticSearchMutation.createDeleteRequest("some_index", "some_type", "some_doc_id")),
                null);
            Assertions.fail("Should have thrown the expected exception");
        } catch (Exception e) {
            Assertions.assertSame(differentExceptionType, e);
        }
        verify(restClientMock, times(1)).performRequest(requestCaptor.capture());
    }

    @Test
    public void testTransportFailureRetriedWhenEnabled() throws IOException {
        //A connection reset produces no response, so no status code can match it; whether it is reattempted is
        //decided by its own switch, on the same attempt budget as a status code
        IOException connectionReset = new SocketException("Connection reset");
        IOException expectedFinalException = new IOException("Expected");
        try (RestElasticSearchClient restClientUnderTest = createClient(1, Collections.emptySet())) {
            restClientUnderTest.setRetryTransportFailures(true);
            when(restClientMock.performRequest(any()))
                .thenThrow(connectionReset)
                .thenThrow(expectedFinalException);
            restClientUnderTest.bulkRequest(Collections.singletonList(
                ElasticSearchMutation.createDeleteRequest("some_index", "some_type", "some_doc_id")), null);
            Assertions.fail("Should have thrown the expected exception after the reattempt");
        } catch (Exception actualException) {
            Assertions.assertSame(expectedFinalException, actualException);
        }
        verify(restClientMock, times(2)).performRequest(requestCaptor.capture());
    }

    @Test
    public void testTransportFailureWrappedByTheClientIsRecognised() throws IOException {
        //RestClient rewraps the failure of a node attempt while unwrapping the future it waited on, so the transport
        //failure can sit below the exception which is thrown
        IOException wrapped = new IOException("node attempt failed", new SocketTimeoutException("read timed out"));
        IOException expectedFinalException = new IOException("Expected");
        try (RestElasticSearchClient restClientUnderTest = createClient(1, Collections.emptySet())) {
            restClientUnderTest.setRetryTransportFailures(true);
            when(restClientMock.performRequest(any()))
                .thenThrow(wrapped)
                .thenThrow(expectedFinalException);
            restClientUnderTest.bulkRequest(Collections.singletonList(
                ElasticSearchMutation.createDeleteRequest("some_index", "some_type", "some_doc_id")), null);
            Assertions.fail("Should have thrown the expected exception after the reattempt");
        } catch (Exception actualException) {
            Assertions.assertSame(expectedFinalException, actualException);
        }
        verify(restClientMock, times(2)).performRequest(requestCaptor.capture());
    }

    @Test
    public void testTransportFailureNotRetriedWhenDisabled() throws IOException {
        IOException connectionReset = new SocketException("Connection reset");
        try (RestElasticSearchClient restClientUnderTest = createClient(3, Collections.emptySet())) {
            //setRetryTransportFailures is never called, so the switch is off and the attempt budget is irrelevant
            when(restClientMock.performRequest(any())).thenThrow(connectionReset);
            restClientUnderTest.bulkRequest(Collections.singletonList(
                ElasticSearchMutation.createDeleteRequest("some_index", "some_type", "some_doc_id")), null);
            Assertions.fail("Should have thrown the transport failure without a reattempt");
        } catch (Exception actualException) {
            Assertions.assertSame(connectionReset, actualException);
        }
        verify(restClientMock, times(1)).performRequest(requestCaptor.capture());
    }

    //Each wait lies between half of its backoff and all of it, and the backoff grows tenfold up to the largest allowed
    @Test
    public void testRetryWaitIsDrawnFromTheUpperHalfOfTheBackoff() throws IOException {
        //Just throw an exception when there's an attempt to look up the ES version during instantiation
        when(restClientMock.performRequest(any())).thenThrow(new IOException());
        try (RestElasticSearchClient restClientUnderTest = new RestElasticSearchClient(restClientMock, 0, false,
            3, Collections.emptySet(), 100, 2_000, 100_000_000)) {
            assertWaitsWithin(restClientUnderTest, 0, 50, 100);
            assertWaitsWithin(restClientUnderTest, 1, 500, 1_000);
            assertWaitsWithin(restClientUnderTest, 2, 1_000, 2_000);
        }
    }

    private static void assertWaitsWithin(RestElasticSearchClient client, int retryCount, long least, long most) {
        final LongSummaryStatistics waits = IntStream.range(0, 1_000)
            .mapToLong(i -> client.retryWaitMs(retryCount)).summaryStatistics();
        Assertions.assertTrue(waits.getMin() >= least && waits.getMax() <= most, waits.toString());
        //Spread over the range: 1,000 uniform draws all miss its lowest or its highest quarter with a negligible chance
        final long quarter = (most - least) / 4;
        Assertions.assertTrue(waits.getMin() < least + quarter && waits.getMax() > most - quarter, waits.toString());
    }

    @Test
    public void testInterruptedRetryWaitRestoresTheInterruptStatus() throws IOException {
        //Thread.sleep clears the interrupt status when it throws. The wait has to put it back, because
        //BackendOperation above relies on it to abort its own backoff rather than reattempting for the whole budget
        doReturn(429).when(statusLine).getStatusCode();
        doReturn(statusLine).when(response).getStatusLine();
        doReturn(response).when(responseException).getResponse();
        try (RestElasticSearchClient restClientUnderTest = createClient(1, Sets.newHashSet(429))) {
            when(restClientMock.performRequest(any())).thenThrow(responseException);
            Thread.currentThread().interrupt();
            Assertions.assertThrows(RuntimeException.class, () -> restClientUnderTest.bulkRequest(
                Collections.singletonList(
                    ElasticSearchMutation.createDeleteRequest("some_index", "some_type", "some_doc_id")), null));
            Assertions.assertTrue(Thread.currentThread().isInterrupted(),
                "the interrupt status must survive the retry wait");
        } finally {
            //Reads and clears the status, so it cannot leak into the next test
            Thread.interrupted();
        }
    }
}

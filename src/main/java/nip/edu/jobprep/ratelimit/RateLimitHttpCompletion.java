package nip.edu.jobprep.ratelimit;

import jakarta.servlet.RequestDispatcher;
import jakarta.servlet.ServletException;
import org.apache.catalina.AccessLog;
import org.apache.catalina.connector.ClientAbortException;
import org.apache.catalina.connector.Request;
import org.apache.catalina.connector.Response;
import org.apache.catalina.valves.ValveBase;
import org.apache.coyote.ActionCode;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;

final class RateLimitHttpCompletion extends ValveBase implements AccessLog {
    private final RateLimitMetrics metrics;
    private boolean requestAttributesEnabled;

    RateLimitHttpCompletion(RateLimitMetrics metrics) {
        super(true);
        this.metrics = metrics;
    }

    @Override
    public void invoke(Request request, Response response) throws IOException, ServletException {
        getNext().invoke(request, response);
    }

    @Override
    public void log(Request request, Response response, long time) {
        if (request == null || response == null
                || !(request.getAttribute(RateLimitMetrics.REQUEST_ATTRIBUTE) instanceof RateLimitMetrics.HttpRequest http)) {
            return;
        }

        request.removeAttribute(RateLimitMetrics.REQUEST_ATTRIBUTE);
        // Tomcat calls this after error dispatch and response completion. Its access log uses
        // the same I/O state and abort exception to distinguish an interrupted connection.
        var ioAllowed = new AtomicBoolean();
        request.getCoyoteRequest().action(ActionCode.IS_IO_ALLOWED, ioAllowed);
        boolean aborted = !ioAllowed.get()
                || request.getAttribute(RequestDispatcher.ERROR_EXCEPTION) instanceof ClientAbortException;
        metrics.complete(http, response.getStatus(), aborted);
    }

    @Override
    public void setRequestAttributesEnabled(boolean enabled) {
        requestAttributesEnabled = enabled;
    }

    @Override
    public boolean getRequestAttributesEnabled() {
        return requestAttributesEnabled;
    }
}

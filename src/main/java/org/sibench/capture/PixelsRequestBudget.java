package org.sibench.capture;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;

/** Pixels-only admission window, released after committed transactions are fully projected. */
final class PixelsRequestBudget {
    enum Admission {
        ACCEPT,
        WAIT,
        STOP
    }

    private final long target, maximumInFlight;
    private final RequestBudget requests;
    private long admitted, completed, peakInFlight;

    PixelsRequestBudget(long target, long maximumInFlight) {
        if (target <= 0 || maximumInFlight <= 0)
            throw new IllegalArgumentException("Invalid Pixels request budget");
        this.target = target;
        this.maximumInFlight = maximumInFlight;
        requests = new RequestBudget(target);
    }

    RequestBudget requests() {
        return requests;
    }

    void begin() throws IOException {
        requests.begin(null);
    }

    synchronized Admission admit() throws IOException {
        if (requests.reached()) return Admission.STOP;
        if (admitted - completed == maximumInFlight) return Admission.WAIT;
        admitted = Math.addExact(admitted, 1);
        peakInFlight = Math.max(peakInFlight, admitted - completed);
        return Admission.ACCEPT;
    }

    /** Includes marker transactions, whose calls do not contribute to the request count. */
    synchronized void completed() throws IOException {
        if (completed == admitted)
            throw new IOException("Pixels exported a transaction outside its admission window");
        completed++;
        notifyAll();
    }

    synchronized void awaitProgress() throws InterruptedException {
        wait(100);
    }

    synchronized Map<String, Object> report() {
        long actual = requests.count();
        var report = new LinkedHashMap<String, Object>();
        report.put(
                "status",
                completed != admitted
                        ? "incomplete"
                        : actual < target ? "target_not_reached" : "complete");
        report.put("target_requests", target);
        report.put("effective_requests", actual);
        report.put("overshoot_requests", Math.max(0, actual - target));
        report.put("shortfall_requests", Math.max(0, target - actual));
        report.put("admitted_transactions", admitted);
        report.put("completed_transactions", completed);
        report.put("max_in_flight_transactions", maximumInFlight);
        report.put("peak_in_flight_transactions", peakInFlight);
        return report;
    }

    synchronized void finish() throws IOException {
        if (completed != admitted)
            throw new IOException("Pixels request budget has unprojected transactions");
        if (!requests.reached())
            throw new IOException(
                    "Pixels CDC input or transaction prefix ended before its request target: "
                            + requests.count()
                            + " / "
                            + target);
        requests.end();
    }
}

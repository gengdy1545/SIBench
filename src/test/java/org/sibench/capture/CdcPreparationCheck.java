package org.sibench.capture;

import static org.junit.Assert.*;
import static org.sibench.config.ConfigValues.*;

import org.junit.Test;

/** Explicit real-PG capture checks, with eight baseline rows and independently observed commits. */
public class CdcPreparationCheck {
    @Test(timeout = 240_000)
    public void hybenchPreparationCommandPublishesBoundInput() throws Exception {
        CdcCaptureFixture.prepareHybench(false);
    }

    @Test(timeout = 240_000)
    public void xpPreparationCommandPublishesBoundInput() throws Exception {
        CdcCaptureFixture.prepareHybench(false, "xp");
    }

    @Test
    public void realPostgresPublishesPortableCompleteRowChangesWithoutPixels() throws Exception {
        CdcCaptureFixture.run(false, true);
    }

    @Test
    public void terminatedCaptureCannotPublishACompleteInput() throws Exception {
        CdcCaptureFixture.run(true, false);
    }
}

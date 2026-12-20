package com.flinkdocs.ch09;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class UdfJobTest {

    @Test
    void maskPhoneShouldHideMiddleDigits() {
        UdfJob.MaskPhoneFunction function = new UdfJob.MaskPhoneFunction();
        assertEquals("138****5678", function.eval("13812345678"));
        assertEquals("***", function.eval("123"));
        assertEquals("***", function.eval(null));
    }
}

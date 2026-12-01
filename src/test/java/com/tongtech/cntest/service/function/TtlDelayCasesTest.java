package com.tongtech.cntest.service.function;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class TtlDelayCasesTest {

    @Test
    void parseDelayLevelFromPayload() {
        assertEquals(3, TtlDelayCases.parseDelayLevel("delay-3s-num-0"));
        assertEquals(20, TtlDelayCases.parseDelayLevel("delay-20s-num-1"));
        assertEquals(-1, TtlDelayCases.parseDelayLevel("delay-3s-num"));
        assertEquals(-1, TtlDelayCases.parseDelayLevel("other"));
        assertEquals(-1, TtlDelayCases.parseDelayLevel(null));
    }
}

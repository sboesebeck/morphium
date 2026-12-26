package de.caluga.test;

import org.slf4j.Logger;

public class OutputHelper {

    public static void figletOutput(Logger log, String message) {
        String line = "=".repeat(Math.max(40, message.length()));
        log.info(line);
        log.info(message);
        log.info(line);
    }
}

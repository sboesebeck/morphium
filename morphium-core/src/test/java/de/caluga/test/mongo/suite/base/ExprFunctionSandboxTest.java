package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.math.BigDecimal;
import java.util.Date;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("core")
@Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class ExprFunctionSandboxTest {
    private static int code(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof MorphiumDriverException e && e.getMongoCode() instanceof Number n) {
                return n.intValue();
            }
        }
        return -1;
    }

    @Test
    public void argumentsStayDataAndUnsupportedTypesAreRefused() {
        Expr echo = Expr.function("function(x){ return x; }", List.of(Expr.field("v")));
        for (String s : List.of("a\\", "a\nb", "\\\"+String(1337*2)) //", "\"); while(true){}; (\"")) {
            assertEquals(s, echo.evaluate(Doc.of("v", s)), s);
        }
        MorphiumDriverException bad = assertThrows(MorphiumDriverException.class,
                () -> Expr.function("function(x){ return x; }", List.of(Expr.field("v")))
                    .evaluate(Doc.of("v", new BigDecimal("1.5"))));
        assertTrue(bad.getMessage().contains("Unsupported"), bad.getMessage());
    }

    @Test
    public void valuesConvertStructurallyAndErrorsStayCoded() {
        Date date = new Date(123456789L);
        String hex = new ObjectId().toHexString();
        Object ret = Expr.function("function(x){ return { d: x.d instanceof Date, a: x.a, hex: x.id.str, when: x.d }; }",
                List.of(Expr.field("v"))).evaluate(Doc.of("v", Doc.of("d", date, "a", List.of(1, "x"), "id", new ObjectId(hex))));
        Map<?, ?> m = assertInstanceOf(Map.class, ret);
        assertEquals(Boolean.TRUE, m.get("d"));
        assertEquals(List.of(1, "x"), m.get("a"));
        assertEquals(hex, m.get("hex"));
        assertEquals(date, m.get("when"));

        Expr boom = Expr.function("function(x){ throw new Error('boom'); }", List.of(Expr.field("v")));
        MorphiumDriverException err = assertThrows(MorphiumDriverException.class, () -> boom.evaluate(Doc.of("v", 1)));
        assertEquals(139, code(err), err.getMessage());
        assertTrue(err.getMessage().contains("boom"), err.getMessage());
    }
}

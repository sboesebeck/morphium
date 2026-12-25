package de.caluga.morphium.config;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a setting whose value must not appear in {@code MorphiumConfig.toString()} or in the log.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.FIELD)
public @interface Secret {

    /**
     * The value is a connection URI: only its userinfo part is secret, the rest stays readable.
     */
    boolean uri() default false;
}

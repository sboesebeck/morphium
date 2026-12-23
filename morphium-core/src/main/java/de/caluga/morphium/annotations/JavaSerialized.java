package de.caluga.morphium.annotations;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Allows a {@link java.io.Serializable} class that is neither {@link Entity} nor {@link Embedded} to be stored as a Java serialization blob, and to be created from one.
 * It has an effect only with {@code objectMappingSettings().setObjectSerializationEnabled(true)}. Every class of the object needs it, superclasses and the types of
 * the fields included; enums and the usual value and collection types of the JDK are allowed without. It is not inherited.
 * <p>
 * Prefer {@link Embedded} or a {@code MorphiumTypeMapper}: a blob cannot be queried, sorted or updated, and is lost when the class changes without a fixed
 * {@code serialVersionUID}.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.TYPE)
public @interface JavaSerialized {
}

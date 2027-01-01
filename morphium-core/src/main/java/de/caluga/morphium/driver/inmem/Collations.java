package de.caluga.morphium.driver.inmem;

import java.text.Collator;
import java.text.ParseException;
import java.text.RuleBasedCollator;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import de.caluga.morphium.Collation;
import de.caluga.morphium.MorphiumException;

/**
 * The one place that turns a collation document into a {@link StringCollator} (GH-709). With ICU4J on the class path the collator is
 * the one of mongod; without it {@code java.text.Collator} approximates it, and a warning says so once.
 */
public final class Collations {

    private static final Logger log = LoggerFactory.getLogger(Collations.class);

    /** clients choose the combinations of the options, so the cache is bounded; it is cleared when full */
    private static final int MAX_CACHED = 256;

    private static final Map<Options, StringCollator> CACHE = new ConcurrentHashMap<>();

    /** whether ICU4J was looked for, which the first collator does, and what was found: null if it is not there */
    private static volatile boolean icuLookedUp;
    private static volatile Icu icu;

    private static final AtomicBoolean APPROXIMATION_WARNED = new AtomicBoolean();

    /** how often the approximation warning was written; for tests */
    static final AtomicInteger APPROXIMATION_WARNINGS = new AtomicInteger();

    private Collations() {
    }

    /**
     * @param collation the collation document in wire form, values of {@link Collation} enums are accepted too
     * @return null for no collation: null, the empty document and the locale {@code simple}
     * @throws IllegalArgumentException for a strength that is no number from 1 to 5
     */
    public static StringCollator of(Map<String, Object> collation) {
        if (collation == null || collation.isEmpty() || "simple".equals(collation.get("locale"))) {
            return null;
        }

        Options options = Options.of(collation);

        Icu library = icu();

        if (library == null) {
            // a new one per call: RuleBasedCollator.compare is synchronized, a shared one would add contention
            return jdk(options);
        }

        StringCollator cached = CACHE.get(options);

        if (cached == null) {
            cached = library.create(options);

            if (CACHE.size() >= MAX_CACHED) {
                CACHE.clear();
            }

            CACHE.put(options, cached);
        }

        return cached;
    }

    /** the options that mongod judges: those of the document and, with ICU, the defaults of the locale */
    static Effective effective(Map<String, Object> collation) {
        // mongod looks at nothing else once the locale is simple
        if ("simple".equals(collation.get("locale"))) {
            return new Effective(3, false, false, false);
        }

        Icu library = icu();

        if (library != null) {
            return library.effective(of(collation));
        }

        Options options = Options.of(collation);
        return new Effective(options.strength() == null ? 3 : options.strength(), Boolean.TRUE.equals(options.caseLevel()),
                "upper".equals(options.caseFirst()) || "lower".equals(options.caseFirst()), Boolean.TRUE.equals(options.backwards()));
    }

    /**
     * The whole collation with the defaults filled in, as mongod holds it on an index: two documents mean the same collation if these
     * are equal. With ICU4J the defaults of the locale count ({@code da} is the same as {@code da} with upper case first).
     */
    static Object effectiveSpec(Map<String, Object> collation) {
        if (collation == null || collation.isEmpty() || "simple".equals(collation.get("locale"))) {
            return "simple";
        }

        Icu library = icu();

        if (library != null) {
            return library.spec(Options.of(collation).locale(), of(collation));
        }

        Options o = Options.of(collation);
        return new Options(o.locale(), o.strength() == null ? 3 : o.strength(), Boolean.TRUE.equals(o.caseLevel()),
                o.caseFirst() == null ? "off" : o.caseFirst(), Boolean.TRUE.equals(o.numericOrdering()),
                o.alternate() == null ? "non-ignorable" : o.alternate(), o.maxVariable() == null ? "punct" : o.maxVariable(),
                Boolean.TRUE.equals(o.backwards()), Boolean.TRUE.equals(o.normalization()));
    }

    private static Icu icu() {
        return icuLookedUp ? icu : lookUpIcu();
    }

    /**
     * The only place that names {@link IcuCollations}. The lookup comes right before it, as for zstd in {@code Compressors}: without the library it
     * always fails in a native image, so what follows is unreachable there and the image builds. A flag that is checked elsewhere is not enough.
     */
    private static synchronized Icu lookUpIcu() {
        if (!icuLookedUp) {
            Icu found = null;

            try {
                Class.forName("com.ibm.icu.text.Collator");
                found = new IcuCollations();
                found.probe();
            } catch (ClassNotFoundException e) {
                // not on the class path: the optional dependency is not there
            } catch (LinkageError | RuntimeException e) {
                found = null;
                log.warn("icu4j is on the class path but does not work, collations fall back to java.text.Collator: {}", e.toString());
            }

            icu = found;
            icuLookedUp = true;
        }

        return icu;
    }

    /** what {@link IcuCollations} does, without a type of the library */
    interface Icu {

        /** fails if the library or its data do not load */
        void probe();

        StringCollator create(Options options);

        Effective effective(StringCollator collator);

        Options spec(String locale, StringCollator collator);
    }

    private static StringCollator jdk(Options options) {
        Locale locale = Locale.ROOT;

        if (!options.locale().isEmpty()) {
            // the ids of mongod are ICU ids: ll_CC, ll_Ssss and @collation=type
            String tag = options.locale().replace('_', '-');
            int type = tag.indexOf("@collation=");

            if (type >= 0) {
                tag = tag.substring(0, type) + "-u-co-" + tag.substring(type + "@collation=".length());
            }

            locale = Locale.forLanguageTag(tag);
        }

        var coll = Collator.getInstance(locale);

        if ("upper".equals(options.caseFirst())) {
            try {
                coll = new RuleBasedCollator(
                                ((RuleBasedCollator) coll).getRules() + ",A<a,B<b,C<c,D<d,E<e,F<f,G<g,H<h,I<i,J<j,K<k,L<l,M<m,N<n,O<o,P<p,Q<q,R<r,S<s,T<t,U<u,V<v,W<w,X<x,Y<y,Z<z,\u00d6<\u00f6,\u00dc<\u00fc,\u00c4<\u00e4");
            } catch (ParseException e) {
                throw new MorphiumException(e);
            }
        }

        if (options.strength() != null) {
            coll.setStrength(switch (options.strength()) {
                case 1 -> Collator.PRIMARY;
                case 2 -> Collator.SECONDARY;
                case 3 -> Collator.TERTIARY;
                // Java has no quaternary level, IDENTICAL is the closest one that is at least as strong
                default -> Collator.IDENTICAL;
            });
        }

        warnIfApproximated(options);
        return new JdkStringCollator(coll);
    }

    private static void warnIfApproximated(Options options) {
        boolean approximated = options.strength() != null && options.strength() != 3
                               || Boolean.TRUE.equals(options.caseLevel())
                               || Boolean.TRUE.equals(options.numericOrdering())
                               || "shifted".equals(options.alternate())
                               || Boolean.TRUE.equals(options.backwards())
                               || Boolean.TRUE.equals(options.normalization())
                               || options.caseFirst() != null && !"off".equals(options.caseFirst())
                               || options.locale().contains("@collation=");

        if (approximated && APPROXIMATION_WARNED.compareAndSet(false, true)) {
            APPROXIMATION_WARNINGS.incrementAndGet();
            log.warn("Collation options are only approximated by java.text.Collator and differ from MongoDB. "
                     + "Add com.ibm.icu:icu4j to the class path for MongoDB matching (#709).");
        }
    }

    private record JdkStringCollator(Collator collator) implements StringCollator {

        @Override
        public int compare(String a, String b) {
            return collator.compare(a, b);
        }

        @Override
        public Object key(String s) {
            return collator.getCollationKey(s);
        }
    }

    /** the effective options: strength as mongo counts it, 1 to 5 */
    record Effective(int strength, boolean caseLevel, boolean caseFirst, boolean backwards) {
    }

    /**
     * The options of a collation document, also the key of the cache. An absent option is null: the tailoring of the locale decides,
     * as on mongod. A value that is not understood counts as absent, a collation of a dump or of a primary is not validated.
     */
    record Options(String locale, Integer strength, Boolean caseLevel, String caseFirst, Boolean numericOrdering, String alternate,
                   String maxVariable, Boolean backwards, Boolean normalization) {

        static Options of(Map<String, Object> collation) {
            return new Options(
                    collation.get("locale") instanceof String s ? s : "",
                    // an explicit null is no strength, as for mongod
                    collation.get("strength") != null ? mongoStrength(collation.get("strength")) : null,
                    flag(collation.get("caseLevel")),
                    text(collation.get("caseFirst")),
                    flag(collation.get("numericOrdering")),
                    text(collation.get("alternate")),
                    text(collation.get("maxVariable")),
                    flag(collation.get("backwards")),
                    flag(collation.get("normalization")));
        }

        private static Boolean flag(Object value) {
            return value instanceof Boolean b ? b : null;
        }

        private static String text(Object value) {
            if (value instanceof Collation.CaseFirst c) {
                return c.getMongoText();
            }

            if (value instanceof Collation.Alternate a) {
                return a.getMongoText();
            }

            if (value instanceof Collation.MaxVariable v) {
                return v.getMongoText();
            }

            return value instanceof String s ? s : null;
        }

        private static int mongoStrength(Object strength) {
            int mongoStrength;

            if (strength instanceof Collation.Strength enumValue) {
                mongoStrength = enumValue.getMongoValue();
            } else if (strength instanceof Number number) {
                mongoStrength = number.intValue();
            } else {
                throw new IllegalArgumentException("Invalid collation strength type: " + strength.getClass().getName()
                        + " (" + strength + "), expected a Number or Collation.Strength");
            }

            if (mongoStrength < 1 || mongoStrength > 5) {
                throw new IllegalArgumentException("Invalid collation strength: " + mongoStrength + " (must be 1-5)");
            }

            return mongoStrength;
        }
    }
}

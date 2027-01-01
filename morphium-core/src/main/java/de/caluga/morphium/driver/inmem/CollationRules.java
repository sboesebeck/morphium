package de.caluga.morphium.driver.inmem;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import de.caluga.morphium.Collation;
import de.caluga.morphium.driver.MorphiumDriverException;

/**
 * MOR-154: the collation of a command, refused with the codes of mongod. The locales are the ones mongod 9.0.4 accepts, measured, not the ones of the JDK. A collation of
 * a dump or of the primary is not checked, and one with a locale that is not in the list behaves as it did before.
 */
public final class CollationRules {

    private static final Set<String> LOCALES = new HashSet<>();

    static {
        add("simple");
        add("""
            af am ar as az be bg bn bo bs ca cs cy da de dz ee el en eo es et fa fi fo fr ga gl gu ha he hi hr hu hy id ig is it ja ka kk kl
            km kn ko ky lb ln lo lt lv mk ml mn mr ms mt my nb ne nl nn om or pa pl ps pt ro ru se si sk sl sq sr sv sw ta te th to tr ug uk
            ur vi yi yo zh zu chr dsb fil haw hsb kok lkt smn wae bs_Cyrl de_AT en_US en_US_POSIX fa_AF fr_CA sr_Latn zh_Hant""");
        typed("big5han emoji eor gb2312han pinyin search standard unihan zhuyin", """
            zh_Hant""");
        typed("big5han emoji eor gb2312han search standard stroke unihan zhuyin", """
            zh""");
        typed("compat emoji eor search", """
            ar""");
        typed("dictionary emoji eor search", """
            si""");
        typed("emoji eor phonebook search", """
            de_AT de""");
        typed("emoji eor phonetic search", """
            ln""");
        typed("emoji eor search", """
            af am as az be bg bo bs_Cyrl bs ca chr cs cy da dsb dz ee el en_US_POSIX en_US en eo et fa_AF fa fil fo fr_CA fr ga gl gu ha haw
            he hi hr hsb hu hy id ig is it ka kk kl km kok ky lb lkt lo lt lv mk ml mn mr ms mt my nb ne nl nn om or pa pl ps pt ro ru se sk
            sl smn sq sr_Latn sr sw ta te th to tr ug uk ur wae yi yo zu""");
        typed("emoji eor search searchjl unihan", """
            ko""");
        typed("emoji eor search standard", """
            sv""");
        typed("emoji eor search traditional", """
            bn es fi kn vi""");
        typed("emoji eor search unihan", """
            ja""");
    }

    private static final Set<String> FLAGS = Set.of("caseLevel", "numericOrdering", "normalization", "backwards");

    private CollationRules() {
    }

    private static void add(String locales) {
        LOCALES.addAll(List.of(locales.trim().split("\\s+")));
    }

    /** the {@code @collation=} forms of the locales */
    private static void typed(String types, String locales) {
        for (String locale : locales.trim().split("\\s+")) {
            for (String type : types.split(" ")) {
                LOCALES.add(locale + "@collation=" + type);
            }
        }
    }

    static boolean knownLocale(Object locale) {
        return locale instanceof String s && LOCALES.contains(s);
    }

    /**
     * @param collation the collation of a command; null and the empty document are none
     * @throws MorphiumDriverException with the code of mongod
     */
    @SuppressWarnings("unchecked")
    public static void check(Object collation) throws MorphiumDriverException {
        if (collation == null) {
            return;
        }

        if (!(collation instanceof Map<?, ?> map)) {
            throw refused(14, "collation must be an object");
        }

        if (map.isEmpty()) {
            return;
        }

        for (Object key : map.keySet()) {
            switch (String.valueOf(key)) {
                case "locale", "strength", "caseLevel", "caseFirst", "numericOrdering", "alternate", "maxVariable", "backwards", "normalization", "version" -> { }
                default -> throw refused(40415, "BSON field 'Collation." + key + "' is an unknown field.");
            }
        }

        Object locale = map.get("locale");

        if (locale == null) {
            throw refused(40414, "BSON field 'Collation.locale' is missing but a required field");
        }

        if (!(locale instanceof String)) {
            throw refused(14, "BSON field 'Collation.locale' must be a string");
        }

        if (!knownLocale(locale)) {
            throw refused(2, "Field 'locale' is invalid in the collation");
        }

        Object strength = map.get("strength") instanceof Collation.Strength s ? s.getMongoValue() : map.get("strength");

        if (strength != null) {
            if (!(strength instanceof Number n)) {
                throw refused(14, "BSON field 'Collation.strength' must be a number");
            }

            if (n.intValue() < 1 || n.intValue() > 5) {
                throw refused(2, "BSON field 'strength' value must be between 1 and 5");
            }
        }

        for (String flag : FLAGS) {
            if (map.get(flag) != null && !(map.get(flag) instanceof Boolean)) {
                throw refused(14, "BSON field 'Collation." + flag + "' must be a bool");
            }
        }

        Object caseFirst = map.get("caseFirst") instanceof Collation.CaseFirst c ? c.getMongoText() : map.get("caseFirst");
        oneOf("caseFirst", caseFirst, "upper", "lower", "off");
        oneOf("alternate", map.get("alternate") instanceof Collation.Alternate a ? a.getMongoText() : map.get("alternate"), "non-ignorable", "shifted");
        oneOf("maxVariable", map.get("maxVariable") instanceof Collation.MaxVariable v ? v.getMongoText() : map.get("maxVariable"), "punct", "space");

        checkEffective((Map<String, Object>) map);

        Object version = map.get("version");

        if (version != null) {
            if (!(version instanceof String)) {
                throw refused(14, "BSON field 'Collation.version' must be a string");
            }

            if (!"57.1".equals(version)) {
                throw refused(161, "Requested collation version is not available");
            }
        }
    }

    /**
     * GH-709: mongod judges the options of the collator it builds, so the defaults of the locale count too (with ICU4J; without it only
     * what the document says). {@code da} sorts upper case first, {@code fr_CA} is backwards.
     */
    private static void checkEffective(Map<String, Object> collation) throws MorphiumDriverException {
        Collations.Effective effective = Collations.effective(collation);

        if (effective.strength() == 1 && effective.backwards()) {
            throw refused(2, "'backwards' is invalid with 'strength' of 1");
        }

        if (effective.strength() <= 2 && !effective.caseLevel() && effective.caseFirst()) {
            throw refused(2, "'caseFirst' is invalid unless 'caseLevel' is on or 'strength' is greater than 2");
        }
    }

    private static void oneOf(String field, Object value, String... allowed) throws MorphiumDriverException {
        if (value == null) {
            return;
        }

        if (!(value instanceof String)) {
            throw refused(14, "BSON field 'Collation." + field + "' must be a string");
        }

        if (!List.of(allowed).contains(value)) {
            throw refused(2, "Enumeration value for field 'Collation." + field + "' is not valid");
        }
    }

    private static MorphiumDriverException refused(int code, String message) {
        MorphiumDriverException ex = new MorphiumDriverException(message);
        ex.setMongoCode(code);
        return ex;
    }
}

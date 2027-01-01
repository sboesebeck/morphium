package de.caluga.morphium.driver.inmem;

import com.ibm.icu.text.Collator;
import com.ibm.icu.text.RuleBasedCollator;
import com.ibm.icu.util.ULocale;

/**
 * The only class that needs icu4j, reached from {@link Collations} after the lookup of the library. Only API of ICU 57.1 is used, the
 * version of mongod 9.0; an application that brings a newer one gets that one.
 */
final class IcuCollations {

    private IcuCollations() {
    }

    /** fails if the library or its data do not load */
    static void probe() {
        Collator.getInstance(ULocale.ROOT).compare("a", "b");
    }

    static StringCollator create(Collations.Options options) {
        RuleBasedCollator collator;

        try {
            collator = (RuleBasedCollator) Collator.getInstance(new ULocale(options.locale()));
        } catch (IllegalArgumentException e) {
            // an id of a dump that ICU cannot read
            collator = (RuleBasedCollator) Collator.getInstance(ULocale.ROOT);
        }

        // only what the document says: an absent option keeps the tailoring of the locale, which is what mongod does
        if (options.strength() != null) {
            collator.setStrength(switch (options.strength()) {
                case 1 -> Collator.PRIMARY;
                case 2 -> Collator.SECONDARY;
                case 3 -> Collator.TERTIARY;
                case 4 -> Collator.QUATERNARY;
                default -> Collator.IDENTICAL;
            });
        }

        if (options.caseLevel() != null) {
            collator.setCaseLevel(options.caseLevel());
        }

        if ("upper".equals(options.caseFirst())) {
            collator.setUpperCaseFirst(true);
        } else if ("lower".equals(options.caseFirst())) {
            collator.setLowerCaseFirst(true);
        } else if ("off".equals(options.caseFirst())) {
            collator.setUpperCaseFirst(false);
            collator.setLowerCaseFirst(false);
        }

        if (options.numericOrdering() != null) {
            collator.setNumericCollation(options.numericOrdering());
        }

        if ("shifted".equals(options.alternate())) {
            collator.setAlternateHandlingShifted(true);
        } else if ("non-ignorable".equals(options.alternate())) {
            collator.setAlternateHandlingShifted(false);
        }

        if ("punct".equals(options.maxVariable())) {
            collator.setMaxVariable(Collator.ReorderCodes.PUNCTUATION);
        } else if ("space".equals(options.maxVariable())) {
            collator.setMaxVariable(Collator.ReorderCodes.SPACE);
        }

        if (options.backwards() != null) {
            collator.setFrenchCollation(options.backwards());
        }

        if (options.normalization() != null) {
            collator.setDecomposition(options.normalization() ? Collator.CANONICAL_DECOMPOSITION : Collator.NO_DECOMPOSITION);
        }

        collator.freeze();
        return new IcuStringCollator(collator);
    }

    static Collations.Effective effective(StringCollator collator) {
        RuleBasedCollator icu = ((IcuStringCollator) collator).collator();
        int strength = switch (icu.getStrength()) {
            case Collator.PRIMARY -> 1;
            case Collator.SECONDARY -> 2;
            case Collator.TERTIARY -> 3;
            case Collator.QUATERNARY -> 4;
            default -> 5;
        };
        return new Collations.Effective(strength, icu.isCaseLevel(), icu.isUpperCaseFirst() || icu.isLowerCaseFirst(), icu.isFrenchCollation());
    }

    static Collations.Options spec(String locale, StringCollator collator) {
        RuleBasedCollator icu = ((IcuStringCollator) collator).collator();
        Collations.Effective effective = effective(collator);
        return new Collations.Options(locale, effective.strength(), effective.caseLevel(),
                icu.isUpperCaseFirst() ? "upper" : icu.isLowerCaseFirst() ? "lower" : "off", icu.getNumericCollation(),
                icu.isAlternateHandlingShifted() ? "shifted" : "non-ignorable",
                icu.getMaxVariable() == Collator.ReorderCodes.SPACE ? "space" : "punct", effective.backwards(),
                icu.getDecomposition() == Collator.CANONICAL_DECOMPOSITION);
    }

    private record IcuStringCollator(RuleBasedCollator collator) implements StringCollator {

        @Override
        public int compare(String a, String b) {
            return collator.compare(a, b);
        }

        @Override
        public Object key(String s) {
            return collator.getCollationKey(s);
        }
    }
}

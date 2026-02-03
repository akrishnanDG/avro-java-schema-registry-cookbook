package com.bank.ch07.rules;

import org.apache.avro.specific.SpecificRecord;

import java.util.function.Function;

/**
 * Validates credit card numbers using the Luhn algorithm.
 * 
 * <p>The Luhn algorithm cannot be expressed in CEL, so we implement
 * it as a custom Java rule.</p>
 *
 * @param <T> Type of the Avro record containing a card number field
 */
public class LuhnValidationRule<T extends SpecificRecord> implements CustomValidationRule<T> {

    private final Function<T, String> cardNumberExtractor;

    /**
     * Creates a Luhn validation rule.
     *
     * @param cardNumberExtractor Function to extract card number from record
     */
    public LuhnValidationRule(Function<T, String> cardNumberExtractor) {
        this.cardNumberExtractor = cardNumberExtractor;
    }

    @Override
    public String getName() {
        return "luhn-checksum-validation";
    }

    @Override
    public boolean validate(T record) {
        String cardNumber = cardNumberExtractor.apply(record);
        if (cardNumber == null || cardNumber.isBlank()) {
            return true; // Null card numbers pass (use a separate required check)
        }
        
        // Remove any spaces or dashes
        String cleanNumber = cardNumber.replaceAll("[\\s-]", "");
        
        return isValidLuhn(cleanNumber);
    }

    @Override
    public String getErrorMessage(T record) {
        String cardNumber = cardNumberExtractor.apply(record);
        return String.format("Card number fails Luhn checksum: %s", maskCardNumber(cardNumber));
    }

    @Override
    public FailureAction getFailureAction() {
        return FailureAction.ERROR;
    }

    /**
     * Validates a number using the Luhn algorithm.
     * 
     * <p>Algorithm:</p>
     * <ol>
     *   <li>Starting from the rightmost digit, double every second digit</li>
     *   <li>If doubling results in a number > 9, subtract 9</li>
     *   <li>Sum all digits</li>
     *   <li>If sum is divisible by 10, the number is valid</li>
     * </ol>
     */
    private boolean isValidLuhn(String number) {
        if (!number.matches("\\d+")) {
            return false;
        }
        
        int sum = 0;
        boolean alternate = false;
        
        for (int i = number.length() - 1; i >= 0; i--) {
            int digit = Character.getNumericValue(number.charAt(i));
            
            if (alternate) {
                digit *= 2;
                if (digit > 9) {
                    digit -= 9;
                }
            }
            
            sum += digit;
            alternate = !alternate;
        }
        
        return sum % 10 == 0;
    }

    /**
     * Masks a card number to show only last 4 digits.
     */
    private String maskCardNumber(String number) {
        if (number == null || number.length() < 4) {
            return "****";
        }
        return "****" + number.substring(number.length() - 4);
    }

    // =========================================================================
    // Test cases
    // =========================================================================

    public static void main(String[] args) {
        // Test the Luhn algorithm
        String[] validCards = {
            "4532015112830366",   // Visa
            "5425233430109903",   // Mastercard
            "374245455400126",    // Amex
            "6011000990139424"    // Discover
        };
        
        String[] invalidCards = {
            "4532015112830367",   // Changed last digit
            "1234567890123456",   // Random numbers
        };
        
        LuhnValidationRule<SpecificRecord> rule = new LuhnValidationRule<>(r -> null);
        
        System.out.println("Valid card tests:");
        for (String card : validCards) {
            boolean valid = rule.isValidLuhn(card);
            System.out.printf("  %s: %s%n", card, valid ? "✓ VALID" : "✗ INVALID");
        }
        
        System.out.println("\nInvalid card tests:");
        for (String card : invalidCards) {
            boolean valid = rule.isValidLuhn(card);
            System.out.printf("  %s: %s%n", card, valid ? "✓ VALID" : "✗ INVALID");
        }
    }
}

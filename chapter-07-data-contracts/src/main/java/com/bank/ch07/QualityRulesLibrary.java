package com.bank.ch07;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.regex.Pattern;

/**
 * Library of 18+ common validation patterns as CEL expressions.
 * 
 * <p>These rules can be registered with schemas in Schema Registry
 * or used as reference for building custom rules.</p>
 */
public class QualityRulesLibrary {

    private static final Logger log = LoggerFactory.getLogger(QualityRulesLibrary.class);

    // =========================================================================
    // REGEX PATTERNS (used in CEL expressions)
    // =========================================================================

    public static final Pattern EMAIL_PATTERN = Pattern.compile(
        "^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,}$"
    );

    public static final Pattern SSN_PATTERN = Pattern.compile(
        "^(?!000|666|9\\d{2})\\d{3}-(?!00)\\d{2}-(?!0000)\\d{4}$"
    );

    public static final Pattern PHONE_E164_PATTERN = Pattern.compile(
        "^\\+[1-9]\\d{1,14}$"
    );

    public static final Pattern US_ZIP_PATTERN = Pattern.compile(
        "^[0-9]{5}(-[0-9]{4})?$"
    );

    public static final Pattern COUNTRY_CODE_PATTERN = Pattern.compile(
        "^[A-Z]{2}$"
    );

    public static final Pattern ROUTING_NUMBER_PATTERN = Pattern.compile(
        "^[0-9]{9}$"
    );

    public static final Pattern CREDIT_CARD_FORMAT_PATTERN = Pattern.compile(
        "^[0-9]{13,19}$"
    );

    public static final Pattern ACCOUNT_NUMBER_PATTERN = Pattern.compile(
        "^[A-Z]{2}[0-9]{10,18}$"
    );

    // =========================================================================
    // CEL RULE DEFINITIONS
    // =========================================================================

    /**
     * Returns all quality rules as CEL expression definitions.
     */
    public static Map<String, RuleDefinition> getAllRules() {
        return Map.ofEntries(
            // 1. Email validation
            Map.entry("validEmail", new RuleDefinition(
                "validEmail",
                "CONDITION",
                "message.email == null || message.email.matches('^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\\\.[a-zA-Z]{2,}$')",
                "DLQ",
                "RFC 5322 compliant email validation"
            )),
            
            // 2. SSN validation (US)
            Map.entry("validSSN", new RuleDefinition(
                "validSSN",
                "CONDITION",
                "message.ssn == null || message.ssn.matches('^(?!000|666|9\\\\d{2})\\\\d{3}-(?!00)\\\\d{2}-(?!0000)\\\\d{4}$')",
                "ERROR",
                "Valid SSN format excluding invalid ranges"
            )),
            
            // 3. SSN masking (on read)
            Map.entry("maskSSN", new RuleDefinition(
                "maskSSN",
                "TRANSFORM",
                "message.ssn == null ? null : (message.ssn.size() >= 4 ? '***-**-' + message.ssn.substring(message.ssn.size() - 4) : '***-**-****')",
                null,
                "Masks SSN to show only last 4 digits"
            )),
            
            // 4. Age validation (0-150)
            Map.entry("validAge", new RuleDefinition(
                "validAge",
                "CONDITION",
                "message.age == null || (message.age >= 0 && message.age <= 150)",
                "ERROR",
                "Age must be realistic (0-150)"
            )),
            
            // 5. Adult requirement (18+)
            Map.entry("adultRequired", new RuleDefinition(
                "adultRequired",
                "CONDITION",
                "message.age == null || message.age >= 18",
                "ERROR",
                "Account holder must be 18+ for banking products"
            )),
            
            // 6. Phone E.164 validation
            Map.entry("validPhoneE164", new RuleDefinition(
                "validPhoneE164",
                "CONDITION",
                "message.phone == null || message.phone.matches('^\\\\+[1-9]\\\\d{1,14}$')",
                "DLQ",
                "E.164 international phone format"
            )),
            
            // 7. Currency code (ISO 4217)
            Map.entry("validCurrency", new RuleDefinition(
                "validCurrency",
                "CONDITION",
                "message.currency in ['USD', 'EUR', 'GBP', 'JPY', 'CAD', 'AUD', 'CHF', 'CNY', 'INR', 'MXN']",
                "ERROR",
                "ISO 4217 currency codes"
            )),
            
            // 8. Positive amount
            Map.entry("positiveAmount", new RuleDefinition(
                "positiveAmount",
                "CONDITION",
                "message.amount > 0",
                "ERROR",
                "Transaction amount must be positive"
            )),
            
            // 9. AML check (amounts over $10,000)
            Map.entry("amlAmountCheck", new RuleDefinition(
                "amlAmountCheck",
                "CONDITION",
                "message.amount <= 10000 || message.amlApproved == true",
                "DLQ",
                "Amounts over $10,000 require AML approval"
            )),
            
            // 10. Credit card format
            Map.entry("validCreditCardFormat", new RuleDefinition(
                "validCreditCardFormat",
                "CONDITION",
                "message.cardNumber == null || message.cardNumber.matches('^[0-9]{13,19}$')",
                "ERROR",
                "Basic card number format (13-19 digits)"
            )),
            
            // 11. Credit card masking
            Map.entry("maskCreditCard", new RuleDefinition(
                "maskCreditCard",
                "TRANSFORM",
                "message.cardNumber == null ? null : '****-****-****-' + message.cardNumber.substring(message.cardNumber.size() - 4)",
                null,
                "PCI DSS compliant masking"
            )),
            
            // 12. Routing number (US ABA)
            Map.entry("validRoutingNumber", new RuleDefinition(
                "validRoutingNumber",
                "CONDITION",
                "message.routingNumber == null || message.routingNumber.matches('^[0-9]{9}$')",
                "ERROR",
                "US ABA routing number - 9 digits"
            )),
            
            // 13. ZIP code (US)
            Map.entry("validZipCode", new RuleDefinition(
                "validZipCode",
                "CONDITION",
                "message.zipCode == null || message.zipCode.matches('^[0-9]{5}(-[0-9]{4})?$')",
                "DLQ",
                "US ZIP code (5 digits or ZIP+4)"
            )),
            
            // 14. Country code (ISO 3166-1 alpha-2)
            Map.entry("validCountryCode", new RuleDefinition(
                "validCountryCode",
                "CONDITION",
                "message.country == null || (message.country.size() == 2 && message.country.matches('^[A-Z]{2}$'))",
                "ERROR",
                "ISO 3166-1 alpha-2 country code"
            )),
            
            // 15. Account number format
            Map.entry("validAccountNumber", new RuleDefinition(
                "validAccountNumber",
                "CONDITION",
                "message.accountNumber.matches('^[A-Z]{2}[0-9]{10,18}$')",
                "ERROR",
                "Account format: 2 letter prefix + 10-18 digits"
            )),
            
            // 16. Non-negative balance
            Map.entry("nonNegativeBalance", new RuleDefinition(
                "nonNegativeBalance",
                "CONDITION",
                "message.balance >= 0",
                "ERROR",
                "Balance cannot be negative"
            )),
            
            // 17. Fraud score range
            Map.entry("validFraudScore", new RuleDefinition(
                "validFraudScore",
                "CONDITION",
                "message.fraudScore >= 0 && message.fraudScore <= 100",
                "ERROR",
                "Fraud score must be 0-100"
            )),
            
            // 18. High fraud score alert
            Map.entry("highFraudScoreAlert", new RuleDefinition(
                "highFraudScoreAlert",
                "CONDITION",
                "message.fraudScore < 75",
                "DLQ",
                "Transactions with fraud score >= 75 require review"
            )),
            
            // =========================================================================
            // ADDITIONAL RULES FROM CONFLUENT DATA CONTRACTS DOC
            // =========================================================================
            
            // 19. Address present and non-empty
            Map.entry("addressPresent", new RuleDefinition(
                "addressPresent",
                "CONDITION",
                "has(message.address) && message.address.street != '' && message.address.city != ''",
                "ERROR",
                "Address must be present with non-empty street and city"
            )),
            
            // 20. Valid hostname
            Map.entry("validHostname", new RuleDefinition(
                "validHostname",
                "CONDITION",
                "message.hostname == null || message.hostname.matches('^([a-zA-Z0-9]([a-zA-Z0-9\\\\-]{0,61}[a-zA-Z0-9])?\\\\.)+[a-zA-Z]{2,}$')",
                "ERROR",
                "Valid DNS hostname format"
            )),
            
            // 21. Valid UUID
            Map.entry("validUUID", new RuleDefinition(
                "validUUID",
                "CONDITION",
                "message.id == null || message.id.matches('^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$')",
                "ERROR",
                "Valid UUID v4 format"
            )),
            
            // 22. US Phone 10 digits (without country code)
            Map.entry("validUSPhone10", new RuleDefinition(
                "validUSPhone10",
                "CONDITION",
                "message.phone == null || message.phone.matches('^[2-9]\\\\d{2}[2-9]\\\\d{6}$')",
                "DLQ",
                "US phone: 10 digits, valid area code (2-9 start)"
            )),
            
            // 23. Allowed channels (enum validation)
            Map.entry("validChannel", new RuleDefinition(
                "validChannel",
                "CONDITION",
                "message.channel in ['MOBILE', 'WEB', 'BRANCH', 'ATM', 'PHONE', 'API']",
                "ERROR",
                "Transaction channel must be from allowed list"
            )),
            
            // 24. Age range 18-120
            Map.entry("validAdultAge", new RuleDefinition(
                "validAdultAge",
                "CONDITION",
                "message.age == null || (message.age >= 18 && message.age <= 120)",
                "ERROR",
                "Age must be between 18 and 120 for account holders"
            )),
            
            // 25. Date chronology (endDate after startDate)
            Map.entry("validDateChronology", new RuleDefinition(
                "validDateChronology",
                "CONDITION",
                "message.startDate == null || message.endDate == null || timestamp(message.endDate) > timestamp(message.startDate)",
                "ERROR",
                "End date must be after start date"
            )),
            
            // 26. US State code logic
            Map.entry("validUSStateCode", new RuleDefinition(
                "validUSStateCode",
                "CONDITION",
                "message.state == null || message.state in ['AL','AK','AZ','AR','CA','CO','CT','DE','FL','GA','HI','ID','IL','IN','IA','KS','KY','LA','ME','MD','MA','MI','MN','MS','MO','MT','NE','NV','NH','NJ','NM','NY','NC','ND','OH','OK','OR','PA','RI','SC','SD','TN','TX','UT','VT','VA','WA','WV','WI','WY','DC','PR','VI','GU','AS','MP']",
                "ERROR",
                "Valid US state or territory code"
            )),
            
            // 27. Business Tax ID requirement
            Map.entry("businessTaxIdRequired", new RuleDefinition(
                "businessTaxIdRequired",
                "CONDITION",
                "message.accountType != 'BUSINESS' || (has(message.taxId) && message.taxId.matches('^\\\\d{2}-\\\\d{7}$'))",
                "ERROR",
                "Business accounts require valid EIN (XX-XXXXXXX)"
            )),
            
            // 28. PII field validation (composite)
            Map.entry("piiFieldsValid", new RuleDefinition(
                "piiFieldsValid",
                "CONDITION",
                "(message.ssn == null || message.ssn.matches('^\\\\d{3}-\\\\d{2}-\\\\d{4}$')) && (message.dateOfBirth == null || message.dateOfBirth.matches('^\\\\d{4}-\\\\d{2}-\\\\d{2}$'))",
                "ERROR",
                "PII fields must be properly formatted"
            )),
            
            // 29. Email XOR Phone (exactly one required)
            Map.entry("emailXorPhone", new RuleDefinition(
                "emailXorPhone",
                "CONDITION",
                "(has(message.email) && message.email != '' && (!has(message.phone) || message.phone == '')) || (has(message.phone) && message.phone != '' && (!has(message.email) || message.email == ''))",
                "ERROR",
                "Exactly one of email or phone is required (not both)"
            )),
            
            // 30. Email OR Phone required (at least one)
            Map.entry("emailOrPhoneRequired", new RuleDefinition(
                "emailOrPhoneRequired",
                "CONDITION",
                "(has(message.email) && message.email != '') || (has(message.phone) && message.phone != '')",
                "ERROR",
                "At least one of email or phone is required"
            )),
            
            // 31. Order total tolerance (items sum matches total within tolerance)
            Map.entry("orderTotalTolerance", new RuleDefinition(
                "orderTotalTolerance",
                "CONDITION",
                "math.abs(message.total - message.itemsSum) <= 0.01",
                "ERROR",
                "Order total must match items sum within $0.01 tolerance"
            )),
            
            // 32. Timestamp freshness (not older than 24 hours)
            Map.entry("timestampFreshness", new RuleDefinition(
                "timestampFreshness",
                "CONDITION",
                "!has(message.eventTime) || (now - timestamp(message.eventTime)) < duration('24h')",
                "DLQ",
                "Events older than 24 hours are rejected"
            )),
            
            // 33. Required non-empty string
            Map.entry("requiredNonEmpty", new RuleDefinition(
                "requiredNonEmpty",
                "CONDITION",
                "has(message.value) && message.value != ''",
                "ERROR",
                "Field must be present and non-empty"
            ))
        );
    }

    /**
     * Prints all rules in a readable format.
     */
    public static void printAllRules() {
        log.info("=== Quality Rules Library (18+ Patterns) ===");
        log.info("");
        
        getAllRules().values().forEach(rule -> {
            log.info("{}:", rule.name);
            log.info("  Type: {}", rule.kind);
            log.info("  CEL: {}", rule.expression);
            if (rule.onFailure != null) {
                log.info("  onFailure: {}", rule.onFailure);
            }
            log.info("  Doc: {}", rule.doc);
            log.info("");
        });
    }

    /**
     * Rule definition structure matching Schema Registry format.
     */
    public record RuleDefinition(
        String name,
        String kind,       // CONDITION or TRANSFORM
        String expression, // CEL expression
        String onFailure,  // ERROR, DLQ, or null for transforms
        String doc
    ) {}

    public static void main(String[] args) {
        printAllRules();
    }
}

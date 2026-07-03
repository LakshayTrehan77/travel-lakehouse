COUNTRY_CURRENCY_REFERENCE = [
    ("US", "USD", "US Dollar"), ("GB", "GBP", "British Pound"), ("DE", "EUR", "Euro"),
    ("FR", "EUR", "Euro"), ("IT", "EUR", "Euro"), ("ES", "EUR", "Euro"),
    ("NL", "EUR", "Euro"), ("BE", "EUR", "Euro"), ("AT", "EUR", "Euro"),
    ("PT", "EUR", "Euro"), ("IE", "EUR", "Euro"), ("FI", "EUR", "Euro"),
    ("GR", "EUR", "Euro"), ("LU", "EUR", "Euro"), ("SI", "EUR", "Euro"),
    ("SK", "EUR", "Euro"), ("EE", "EUR", "Euro"), ("LV", "EUR", "Euro"),
    ("LT", "EUR", "Euro"), ("CY", "EUR", "Euro"), ("MT", "EUR", "Euro"),
    ("HR", "EUR", "Euro"), ("CH", "CHF", "Swiss Franc"), ("SE", "SEK", "Swedish Krona"),
    ("NO", "NOK", "Norwegian Krone"), ("DK", "DKK", "Danish Krone"), ("PL", "PLN", "Polish Zloty"),
    ("CZ", "CZK", "Czech Koruna"), ("HU", "HUF", "Hungarian Forint"), ("RO", "RON", "Romanian Leu"),
    ("BG", "BGN", "Bulgarian Lev"), ("RU", "RUB", "Russian Ruble"), ("UA", "UAH", "Ukrainian Hryvnia"),
    ("TR", "TRY", "Turkish Lira"), ("IS", "ISK", "Icelandic Krona"),
    ("JP", "JPY", "Japanese Yen"), ("CN", "CNY", "Chinese Yuan"), ("IN", "INR", "Indian Rupee"),
    ("KR", "KRW", "South Korean Won"), ("ID", "IDR", "Indonesian Rupiah"), ("MY", "MYR", "Malaysian Ringgit"),
    ("TH", "THB", "Thai Baht"), ("VN", "VND", "Vietnamese Dong"), ("PH", "PHP", "Philippine Peso"),
    ("SG", "SGD", "Singapore Dollar"), ("HK", "HKD", "Hong Kong Dollar"), ("TW", "TWD", "New Taiwan Dollar"),
    ("PK", "PKR", "Pakistani Rupee"), ("BD", "BDT", "Bangladeshi Taka"), ("LK", "LKR", "Sri Lankan Rupee"),
    ("NP", "NPR", "Nepalese Rupee"),
    ("AU", "AUD", "Australian Dollar"), ("NZ", "NZD", "New Zealand Dollar"),
    ("CA", "CAD", "Canadian Dollar"), ("MX", "MXN", "Mexican Peso"), ("BR", "BRL", "Brazilian Real"),
    ("AR", "ARS", "Argentine Peso"), ("CL", "CLP", "Chilean Peso"), ("CO", "COP", "Colombian Peso"),
    ("PE", "PEN", "Peruvian Sol"), ("UY", "UYU", "Uruguayan Peso"),
    ("ZA", "ZAR", "South African Rand"), ("EG", "EGP", "Egyptian Pound"), ("NG", "NGN", "Nigerian Naira"),
    ("KE", "KES", "Kenyan Shilling"), ("GH", "GHS", "Ghanaian Cedi"), ("MA", "MAD", "Moroccan Dirham"),
    ("DZ", "DZD", "Algerian Dinar"), ("TN", "TND", "Tunisian Dinar"), ("ET", "ETB", "Ethiopian Birr"),
    ("TZ", "TZS", "Tanzanian Shilling"), ("UG", "UGX", "Ugandan Shilling"),
    ("SA", "SAR", "Saudi Riyal"), ("AE", "AED", "UAE Dirham"), ("IL", "ILS", "Israeli Shekel"),
    ("QA", "QAR", "Qatari Riyal"), ("KW", "KWD", "Kuwaiti Dinar"), ("BH", "BHD", "Bahraini Dinar"),
    ("OM", "OMR", "Omani Rial"), ("JO", "JOD", "Jordanian Dinar"), ("LB", "LBP", "Lebanese Pound"),
    ("IQ", "IQD", "Iraqi Dinar"),
]

COUNTRY_CURRENCY_COLUMNS = ["country_code", "currency_code", "currency_name"]


def get_currency_reference_df(spark):
    return spark.createDataFrame(COUNTRY_CURRENCY_REFERENCE, COUNTRY_CURRENCY_COLUMNS)

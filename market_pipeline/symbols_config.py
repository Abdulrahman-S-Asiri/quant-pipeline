# المصدر الوحيد لقائمة الأسهم (single source of truth)
# أي تعديل على الأسهم يصير هنا فقط — والباقي يقرأ منه.

SYMBOLS = [
    {"symbol": "IBM",   "company_name": "International Business Machines", "sector": "Technology"},
    {"symbol": "GOOGL", "company_name": "Alphabet Inc.",                   "sector": "Communication Services"},
    {"symbol": "TSLA",  "company_name": "Tesla, Inc.",                     "sector": "Consumer Discretionary"},
    {"symbol": "NVDA",  "company_name": "NVIDIA Corporation",             "sector": "Technology"},
]

# قائمة الرموز فقط — للاستخراج
TICKERS = [s["symbol"] for s in SYMBOLS]

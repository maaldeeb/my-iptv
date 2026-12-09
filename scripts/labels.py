"""Arabic labels for categories and countries."""

CATEGORIES_AR = {
    "general": "عام",
    "news": "أخبار",
    "sports": "رياضة",
    "movies": "أفلام",
    "series": "مسلسلات",
    "kids": "أطفال",
    "animation": "رسوم متحركة",
    "religious": "ديني",
    "music": "موسيقى",
    "documentary": "وثائقي",
    "entertainment": "ترفيه",
    "culture": "ثقافة",
    "education": "تعليم",
    "lifestyle": "أسلوب حياة",
    "cooking": "طبخ",
    "business": "اقتصاد",
    "comedy": "كوميديا",
    "family": "عائلي",
    "travel": "سفر",
    "weather": "طقس",
    "science": "علوم",
    "classic": "كلاسيكي",
    "auto": "سيارات",
    "outdoor": "مغامرات",
    "shop": "تسوق",
    "legislative": "برلماني",
    "public": "قنوات حكومية",
    "relax": "استرخاء",
    "interactive": "تفاعلي",
    "undefined": "منوعات",
}

# Display order: most wanted first
CATEGORY_ORDER = [
    "general", "news", "sports", "movies", "series", "kids", "animation",
    "religious", "documentary", "entertainment", "music", "family", "comedy",
    "culture", "education", "cooking", "lifestyle", "business", "science",
    "travel", "classic", "auto", "outdoor", "weather", "public", "legislative",
    "relax", "shop", "interactive", "undefined",
]

COUNTRIES_AR = {
    "SA": "السعودية", "AE": "الإمارات", "KW": "الكويت", "QA": "قطر",
    "BH": "البحرين", "OM": "عُمان", "YE": "اليمن", "IQ": "العراق",
    "SY": "سوريا", "JO": "الأردن", "LB": "لبنان", "PS": "فلسطين",
    "EG": "مصر", "SD": "السودان", "LY": "ليبيا", "TN": "تونس",
    "DZ": "الجزائر", "MA": "المغرب", "MR": "موريتانيا", "SO": "الصومال",
    "DJ": "جيبوتي", "KM": "جزر القمر", "TR": "تركيا", "IR": "إيران",
    "US": "أمريكا", "UK": "بريطانيا", "GB": "بريطانيا", "FR": "فرنسا",
    "DE": "ألمانيا", "IT": "إيطاليا", "ES": "إسبانيا", "RU": "روسيا",
    "CN": "الصين", "JP": "اليابان", "KR": "كوريا", "IN": "الهند",
    "PK": "باكستان", "CA": "كندا", "AU": "أستراليا", "BR": "البرازيل",
    "NL": "هولندا", "BE": "بلجيكا", "CH": "سويسرا", "SE": "السويد",
    "INT": "دولية",
}

# Gulf first then the rest of the Arab world
ARAB_COUNTRY_ORDER = [
    "SA", "AE", "KW", "QA", "BH", "OM", "YE", "IQ", "JO", "SY", "LB", "PS",
    "EG", "SD", "LY", "TN", "DZ", "MA", "MR", "SO", "DJ", "KM",
]


def flag(code: str) -> str:
    code = (code or "").upper()
    if code == "UK":
        code = "GB"
    if len(code) != 2 or not code.isalpha():
        return "🌐"
    return "".join(chr(0x1F1E6 + ord(c) - ord("A")) for c in code)


def category_ar(cat: str) -> str:
    return CATEGORIES_AR.get(cat, cat.title() if cat else "منوعات")


def country_ar(code: str, fallback: str = "") -> str:
    return COUNTRIES_AR.get((code or "").upper(), fallback or code or "دولية")

// reader/classify.js: broad categories, ported from pipeline/classifier.py (rule stage).
// First match wins, in the same order as the Python rules.

const RULES = [
  ["income", [String.raw`\bsalary\b`, String.raw`\bpayroll\b`, String.raw`\bpay(ment)?\s+from\b`, String.raw`\bwage\b`,
    String.raw`\bmonthly\s+pay\b`, String.raw`\bincome\b`, String.raw`\bremuneration\b`, String.raw`\bbonus\b`, String.raw`\ballowance\b`]],
  ["freelance", [String.raw`\bfreelance\b`, String.raw`\bconsultancy\b`, String.raw`\bconsulting\s+fee\b`,
    String.raw`\bproject\s+pay(ment)?\b`, String.raw`\bupwork\b`, String.raw`\bfiverr\b`, String.raw`\bcontract\s+fee\b`]],
  ["investment", [String.raw`\bdividend\b`, String.raw`\binterest\s+credit\b`, String.raw`\bcoupon\s+payment\b`,
    String.raw`\bcowrywise\b`, String.raw`\brisevest\b`, String.raw`\bstanbic\s+investment\b`, String.raw`\bpiggyvest\b`, String.raw`\binvestment\s+return\b`]],
  ["rent", [String.raw`\brent\b`, String.raw`\bhouserent\b`, String.raw`\bhouse\s+rent\b`, String.raw`\bapartment\b`,
    String.raw`\bservice\s+charge\b`, String.raw`\bfacilities\b`, String.raw`\bproperty\s+(payment|charge)\b`, String.raw`\blandlord\b`]],
  ["utilities", [String.raw`\bekedc\b`, String.raw`\bikedc\b`, String.raw`\babeokuta\s+electricity\b`, String.raw`\bphcn\b`,
    String.raw`\belectric(ity)?\b`, String.raw`\bprepaid\s+token\b`, String.raw`\bpower\s+(bill|token)\b`, String.raw`\bnepa\b`,
    String.raw`\blawma\b`, String.raw`\bwaste\b`, String.raw`\bgarbage\b`, String.raw`\bwater\s+(bill|board)\b`, String.raw`\blwsc\b`,
    String.raw`\binternet\b`, String.raw`\bspectranet\b`, String.raw`\bsmile\b`, String.raw`\bairtel\s+home\b`, String.raw`\bmtn\s+home\b`,
    String.raw`\bgas\s+(bill|supply)\b`, String.raw`\bairgaz\b`, String.raw`\bservice\s+bill\b`, String.raw`\butility\b`]],
  ["subscriptions", [String.raw`\bnetflix\b`, String.raw`\bspotify\b`, String.raw`\bapple\s+(music|tv|icloud|one)\b`,
    String.raw`\bgoogle\s+(one|play|workspace|storage)\b`, String.raw`\bamazon\s+(prime|aws)\b`, String.raw`\bdstv\b`,
    String.raw`\bgotvmax\b`, String.raw`\bstarplus\b`, String.raw`\bshowmax\b`, String.raw`\bchatgpt\b`, String.raw`\bopenai\b`,
    String.raw`\bmidjourney\b`, String.raw`\bcanva\b`, String.raw`\badobe\b`, String.raw`\bmicrosoft\s+(365|office)\b`, String.raw`\bzoom\b`,
    String.raw`\bslack\b`, String.raw`\bnotion\b`, String.raw`\blinkedin\s+premium\b`, String.raw`\bantivirus\b`, String.raw`\bvpn\b`,
    String.raw`\bweb\s+hosting\b`, String.raw`\bdomain\s+renewal\b`, String.raw`\bsubscription\b`,
    "anthropic", String.raw`claude\s*sub`, "googleplay", String.raw`google\s*play`, String.raw`apple\.com`,
    String.raw`\bmonthly\s+(plan|package|charge)\b`]],
  ["food", [String.raw`\bshoprite\b`, String.raw`\bspar\b`, String.raw`\bnovare\b`, String.raw`\bcoldstone\b`,
    String.raw`\bpark\s+'n\s+shop\b`, String.raw`\bleventis\b`, String.raw`\bmarket\b`,
    String.raw`\bdominos\b`, String.raw`\bpizza\s+hut\b`, String.raw`\bkfc\b`, String.raw`\bsuburban\b`,
    String.raw`\bchicken\s+republic\b`, String.raw`\beat\s+'n\s+go\b`, String.raw`\belectim\b`,
    String.raw`\bmr\s+biggs\b`, String.raw`\btantalizers\b`, String.raw`\bfunky\s+fresh\b`,
    String.raw`\bmama\s+cass\b`, String.raw`\bburger\s+king\b`, String.raw`\bhard\s+rock\s+cafe\b`,
    String.raw`\bjumia\s+food\b`, "glovo", String.raw`\bchowdeck\b`,
    "creamery", "ebeano", "supermarket", String.raw`food\s*concepts`, "bistro", String.raw`\bfoodcourt\b`, String.raw`\boluwole\b`,
    String.raw`\brestaurant\b`, String.raw`\bcafe\b`, String.raw`\bfood\b(?!\s+bank)`,
    String.raw`\beating\s+out\b`, String.raw`\bdining\b`, String.raw`\blunch\b`, String.raw`\bbreakfast\b`,
    String.raw`\bsnack\b`, String.raw`\bbakery\b`, String.raw`\bcanteen\b`, String.raw`\bgrocery\b`, String.raw`\bdrink\b`, String.raw`\bbeer\b`]],
  ["transport", [String.raw`\buber\b`, String.raw`\bbolt\b(?!\s+bank)`, String.raw`\bindriver\b`, String.raw`\bgokada\b`,
    String.raw`\bcab\b`, String.raw`\btaxi\b`, String.raw`\bride\s+(sharing|hailing)\b`, String.raw`\bdanfo\b`, String.raw`\bbrt\b`,
    String.raw`\bbike\b`, String.raw`\bokada\b`, String.raw`\bfuel\b`, String.raw`\bpetrol\b`, String.raw`\bdiesel\b`, String.raw`\bgas\s+station\b`,
    String.raw`\btotal\s*(oil|filling|energies)\b`, String.raw`\bfilling\s+station\b`, String.raw`\bconoil\b`, String.raw`\boando\s+filling\b`,
    String.raw`\bflight\b`, String.raw`\bairline\b`, String.raw`\barik\b`, String.raw`\bair\s+peace\b`, "aviation",
    String.raw`\bover(seas|flight)\b`, String.raw`\bairport\b`, String.raw`\bbus\s+(ticket|fare)\b`, String.raw`\btrain\b`,
    String.raw`\bferr(y|ies)\b`, String.raw`\bparking\b`, String.raw`\btoll\b`]],
  ["business", [String.raw`\binvoice\b`, String.raw`\bpurchase\s+order\b`, String.raw`\bwholesale\b`, String.raw`\bsupplier\b`,
    String.raw`\bvendor\b`, String.raw`\bcac\b`, String.raw`\btax\b(?!\s+refund)`, String.raw`\bvat\b`, String.raw`\bfirs\b`,
    String.raw`\bbusiness\s+(expense|payment)\b`, String.raw`\boffice\s+(supplies|rent)\b`, String.raw`\bpayroll\s+(run|payment)\b`,
    String.raw`\bshipping\b`, String.raw`\blogistics\b`, String.raw`\bwaybill\b`, String.raw`\bjumia\s+(seller|merchant)\b`,
    String.raw`\bpaystack\s+(settlement|payout)\b`, String.raw`\bflutterwave\s+settlement\b`]],
  ["transfers", [String.raw`\btransfer\s+(to|from)\b`, String.raw`\btrf\s+(to|from)\b`, String.raw`\bnip\s+transfer\b`,
    String.raw`\bneft\b`, String.raw`\brtgs\b`, String.raw`\bsend\s+money\b`, String.raw`\brecharge\b`, "airtime",
    String.raw`^(fip|uip|cip|iip|nip)[:/]`, String.raw`outward\s+transfer`, String.raw`onb\s*trf`,
    String.raw`\bopay\b`, String.raw`\bpalmpay\b`, String.raw`\bkuda\b`, String.raw`\bmoniepoint\b`, String.raw`\bchipper\b`, String.raw`\bcash\s+transfer\b`]],
].map(([cat, pats]) => [cat, pats.map((p) => new RegExp(p, "i"))]);

const CREDIT_CATS = new Set(["income", "freelance", "investment"]);

export function classify(desc, txType) {
  const d = String(desc ?? "");
  if (txType === "credit") {
    for (const [cat, pats] of RULES) if (CREDIT_CATS.has(cat) && pats.some((p) => p.test(d))) return [cat, 0.95];
    return ["income", 0.70];
  }
  for (const [cat, pats] of RULES) if (!CREDIT_CATS.has(cat) && pats.some((p) => p.test(d))) return [cat, 0.95];
  return ["miscellaneous", 0.50];
}

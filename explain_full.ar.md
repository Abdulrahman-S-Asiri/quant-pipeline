# explain_full — الدليل الكامل لمشروع quant-pipeline

> This is the Arabic version. For the English guide see [explain_full.md](explain_full.md).

هذا المستند يشرح المشروع بالكامل من الصفر. يفترض أنك تعرف Python و SQL. ولا يفترض أي معرفة سابقة بـ Hadoop أو HDFS أو Hive أو Parquet أو Airflow — كل واحد منها مشروح عند أول ذكر له.

اقرأه كاملًا مرة واحدة، ثم استخدم فهرس المحتويات للانتقال السريع بعد ذلك.

---

## المحتويات

1. [ما هذا المشروع](#what-this-project-is)
2. [لماذا وُجد](#why-it-exists)
3. [الصورة الكاملة](#the-big-picture)
4. [الأدوات، ولماذا كل واحدة موجودة](#the-stack)
5. [خريطة المستودع](#repository-map)
6. [تدفق البيانات، مرحلة مرحلة](#data-flow)
7. [شرح الكود، دالة دالة](#code-walkthrough)
8. [شرح البنية التحتية](#infrastructure)
9. [الإعدادات ومتغيرات البيئة](#configuration)
10. [الأسرار](#secrets)
11. [كيف تشغّله](#how-to-run)
12. [مخططات الجداول](#output-schemas)
13. [القرارات التصميمية وأسبابها](#design-decisions)
14. [الوضع الحالي — ما يعمل، وما هو معطّل، وما هو ناقص](#current-state)
15. [مسرد المصطلحات](#glossary)
16. [إلى أين بعد ذلك](#where-to-go-next)

---

<a id="what-this-project-is"></a>

## 1. ما هذا المشروع

`quant-pipeline` هو خط بيانات صغير يعمل بالكامل على جهاز واحد.

مرة كل يوم ينفّذ خمسة أشياء:

1. يحمّل أسعار الأسهم اليومية لأربع شركات — **IBM و GOOGL و TSLA و NVDA** — من واجهة عامة مجانية اسمها Alpha Vantage.
2. ينظّف تلك البيانات باستخدام pandas: يعيد تسمية الحقول ذات الأسماء السيئة، ويحوّل النصوص إلى أرقام حقيقية، ويرتّب حسب التاريخ.
3. يحفظ النتيجة النظيفة كملفات **Parquet** (صيغة ملفات عمودية ومضغوطة).
4. يرفع تلك الملفات إلى **HDFS**، وهو نظام ملفات موزّع، يعمل داخل Docker على نفس الجهاز.
5. يسجّلها كجداول **Hive**، حتى تستطيع الاستعلام عن الملفات بلغة SQL عادية.

ثم يقوم DAG في **Airflow** بتشغيل هذه الخطوات الخمس بالترتيب، حسب جدول زمني، مع إعادة محاولة عند الفشل. كل شيء — Hadoop و Hive و Airflow وقاعدتا بيانات PostgreSQL — يعمل كحاويات Docker يشغّلها ملفا `docker compose`.

النتيجة النهائية: تفتح عميل SQL وتكتب `SELECT * FROM market.prices LIMIT 10;` فتحصل على أسعار أسهم حقيقية، مقروءة من ملفات موجودة داخل نظام ملفات موزّع حقيقي.

---

<a id="why-it-exists"></a>

## 2. لماذا وُجد

هذا **مشروع تعلّم**، وليس منتجًا ولا نظام تداول.

الهدف هو بناء حزمة "البيانات الضخمة" الكلاسيكية — Hadoop + Hive + Airflow — من البداية إلى النهاية، على جهاز تتحكم فيه، وببيانات صغيرة بما يكفي لفهمها. أربعة رموز و100 صف تقريبًا لكل واحد — وهذا مقصود. المهم ليس حجم البيانات. المهم أن كل طبقة من منصة بيانات إنتاجية حقيقية موجودة ومربوطة:

- مصدر بيانات خارجي لا تتحكم فيه (حدود معدّل، حقول ناقصة، استجابات غير مستقرة)،
- طبقة تحويل،
- صيغة ملفات مبنية للتحليلات،
- طبقة تخزين موزّعة،
- محرك استعلام SQL فوق ذلك التخزين،
- منسّق يشغّل كل ذلك حسب جدول ويعيد المحاولة عند الفشل،
- وقواعد بيانات وصفية تحفظ حالة المنسّق ومحرك الاستعلام نفسيهما.

تعلّم هذا محليًا أرخص وأسرع بكثير من تعلّمه على فاتورة سحابية.

**ما هو ليس كذلك:** ليس جاهزًا للإنتاج، وليس آمنًا بما يكفي لعرضه على شبكة، ولا شيء فيه يُعدّ نصيحة مالية أو استثمارية.

---

<a id="the-big-picture"></a>

## 3. الصورة الكاملة

```mermaid
flowchart TD
    subgraph Trigger
        U[أنت] --> AUI[Airflow UI :8080]
        AUI --> DAG[DAG: market_daily_prices]
    end

    subgraph Pipeline
        AV[Alpha Vantage API] -->|JSON over HTTPS| PY[Python + pandas]
        PY -->|clean DataFrames| PQ[Local Parquet files]
        PQ -->|WebHDFS REST upload| HDFS[(HDFS /warehouse/market)]
        HDFS -->|EXTERNAL TABLE points here| HIVE[Hive: market.symbols, market.prices]
    end

    subgraph Consumers
        HIVE --> BEE[Beeline CLI]
        HIVE --> QRY[scripts/query_hive.py]
        HIVE --> CHT[scripts/chart_prices.py]
        CHT --> PNG[artifacts/charts/all_symbols_close.png]
    end

    subgraph Supporting["قواعد داعمة — لا تحتوي بيانات سوق"]
        PG1[(PostgreSQL: Airflow state)]
        PG2[(PostgreSQL: Hive metastore)]
    end

    DAG --> PY
    DAG -.state.-> PG1
    HIVE -.table definitions.-> PG2
```

**الشرح السردي.** تفتح واجهة Airflow في المتصفح وتشغّل الـ DAG. المهمة الأولى تستدعي Alpha Vantage عبر HTTPS وتستقبل JSON، تنظّفه في pandas، وتكتب ملفي Parquet على القرص المحلي داخل حاوية Airflow. المهمة الثانية ترفع الملفين إلى HDFS باستخدام WebHDFS، وهي واجهة HTTP البسيطة الخاصة بـ HDFS. المهمة الثالثة تتصل بـ Hive وتنشئ جدولين *خارجيين* يشيران فقط إلى مجلدات HDFS تلك — لا تُنسخ أي بيانات، Hive فقط يتعلّم أين توجد الملفات وما هي أعمدتها. المهمة الرابعة تنفّذ `COUNT(*)` لكل رمز وتُفشل الـ DAG إذا رجع أي رمز بصفر صفوف.

بعد أن ينتهي ذلك، يستطيع ثلاثة مستهلكين قراءة البيانات: عميل SQL السطري Beeline، وسكربت Python صغير، وسكربت Matplotlib يرسم شبكة 2×2 من مخططات أسعار الإغلاق.

قاعدتا PostgreSQL في الأسفل تستحقان التوضيح لأنهما تربكان الناس: **لا واحدة منهما تخزّن ولو سعر سهم واحد.** إحداهما تحفظ سجلات Airflow نفسه (أي تشغيلات حدثت، وأي مهام نجحت). والأخرى تحفظ *metastore* الخاص بـ Hive — تعريفات الجداول وأسماء الأعمدة ومواقع الملفات. أما الأسعار نفسها فتعيش فقط في ملفات Parquet داخل HDFS.

---

<a id="the-stack"></a>

## 4. الأدوات، ولماذا كل واحدة موجودة

### Alpha Vantage
**ماذا تفعل.** واجهة مجانية لبيانات سوق الأسهم. المشروع يستدعي نقطة واحدة: `TIME_SERIES_DAILY`، التي ترجع تقريبًا آخر 100 يوم تداول من open/high/low/close/volume لرمز معيّن.
**لماذا هي هنا.** مجانية، تحتاج مفتاح API فقط، وترجع JSON غير مرتّب بما يكفي ليصبح لخطوة التنظيف معنى.
**بدونها.** لا تدخل أي بيانات إلى الخط أصلًا.
**تكلفتها.** الطبقة المجانية محدودة المعدّل بشدة، ولهذا ينتظر الـ DAG 15 ثانية بين كل رمز والآخر.

### pandas
**ماذا تفعل.** جداول في الذاكرة (DataFrames). تُستخدم لإعادة تسمية الأعمدة وتحويل الأنواع والترتيب والتصفية.
**لماذا هي هنا.** خطوة التحويل صغيرة بما يكفي بحيث يكون محرك معالجة كامل مثل Spark عبئًا خالصًا.
**بدونها.** ستكتب تحويل JSON إلى جدول يدويًا.

### Parquet
**ماذا تفعل.** صيغة ملفات ثنائية وعمودية. تخزّن أنواع الأعمدة داخل الملف نفسه، وتُضغط جيدًا.
**لماذا هي هنا.** Hive يقرأ Parquet مباشرة ويعرف نوع كل عمود دون أن تعيد تعريفه. أما CSV فسيفقد الأنواع ويكون أكبر بكثير.
**بدونها.** ستخزّن CSV وتصارع استنتاج الأنواع وقت الاستعلام.

### HDFS (نظام ملفات Hadoop الموزّع)
**ماذا يفعل.** نظام ملفات يوزّع الملفات على عدة أجهزة. فيه **NameNode** (يحفظ شجرة المجلدات ويعرف أي جهاز يحمل أي كتلة) و**DataNode** واحد أو أكثر (يحملون البايتات الفعلية).
**لماذا هو هنا.** هو طبقة التخزين التي وُجد هذا المشروع لتعلّمها. هنا يعمل بـ DataNode واحد و`dfs.replication=1`، فهو "موزّع" في البنية فقط.
**بدونه.** ستبقى ملفات Parquet على القرص المحلي ولن يجد Hive ما يشير إليه.

### Hive
**ماذا يفعل.** يضع واجهة SQL فوق الملفات. تعرّف جدولًا، وتخبره أين الملفات وما هي الأعمدة، ثم تكتب SQL عاديًا.
**لماذا هو هنا.** يحوّل مجلدًا من ملفات Parquet إلى شيء قابل للاستعلام. جزءان مهمان:
- **HiveServer2** — ما تتصل به على المنفذ `10000` لتنفيذ SQL.
- **الـ metastore** — خدمة منفصلة (المنفذ `9083`) مدعومة بـ PostgreSQL تتذكّر تعريفات الجداول.

**الجداول الخارجية (External tables)** هي المفهوم الأساسي: `CREATE EXTERNAL TABLE ... LOCATION 'hdfs://...'` تعني "البيانات موجودة أصلًا، فقط صِفها". حذف جدول خارجي يحذف التعريف فقط، ولا يمسّ الملفات أبدًا.
**بدونه.** لن تستطيع تنفيذ SQL على الملفات.

### Airflow
**ماذا يفعل.** يجدول ويشغّل سير العمل. سير العمل هو **DAG** (رسم بياني موجّه غير دوري) — مجموعة **مهام** بينها اعتماديات. يعيد المحاولة عند الفشل، ويحفظ سجل التشغيلات، ويعطيك واجهة ويب.
**لماذا هو هنا.** الخط عبارة عن سلسلة خطوات كل واحدة تعتمد على نجاح سابقتها. وهذا بالضبط دور المنسّق.
**بدونه.** ستشغّل أربعة سكربتات Python يدويًا، بالترتيب، وتأمل أن تلاحظ الأخطاء.

### PostgreSQL ×2
**ماذا تفعلان.** حاويتان منفصلتان تمامًا من PostgreSQL 16.
- `airflow-postgres` — بيانات Airflow الوصفية: تشغيلات الـ DAG، حالات المهام، قيم XCom، جدول المستخدمين.
- `hive-metastore-db` — metastore الخاص بـ Hive: أسماء الجداول، تعريفات الأعمدة، مواقع HDFS.

**لماذا هما هنا.** كل من Airflow و Hive يتطلب قاعدة بيانات علائقية لسجلاته الخاصة. ولا واحدة منهما مستودع بيانات في هذا المشروع.
**ونقولها مرة أخرى:** **لا تُخزَّن أي بيانات سوق في PostgreSQL إطلاقًا.**

### Docker Compose
**ماذا يفعل.** يشغّل الحاويات التسع كلها بأمر واحد، على شبكة مشتركة يستطيع كل واحد فيها الوصول للآخر باسم الخدمة (`namenode`، `hiveserver2`، وهكذا).
**لماذا هو هنا.** تثبيت Hadoop و Hive أصلًا على Windows مؤلم فعلًا. Compose يجعل الحزمة كلها قابلة لإعادة الإنتاج وللحذف.

---

<a id="repository-map"></a>

## 5. خريطة المستودع

```
quant-pipeline/
├── market_pipeline/                 حزمة Python الأساسية — كل منطق الخط
│   ├── __init__.py                  يعرّف الحزمة
│   ├── symbols_config.py            المصدر الوحيد للحقيقة لقائمة الرموز
│   ├── symbols_dataset.py           يبني DataFrame بيانات الشركات
│   ├── extract.py                   يستدعي Alpha Vantage وينظّف الاستجابة
│   ├── warehouse.py                 يبني الـ DataFrames ويكتب Parquet
│   ├── hdfs_client.py               عميل WebHDFS REST، يرفع إلى HDFS
│   └── hive_client.py               اتصال Hive و DDL والتحقق
│
├── airflow/
│   ├── Dockerfile                   صورة Airflow + requirements.txt
│   └── dags/
│       └── market_prices_dag.py     الـ DAG — مجلد الـ DAG الحقيقي
│
├── scripts/                         نقاط دخول يدوية، لا يشغّلها الـ DAG
│   ├── __init__.py
│   ├── query_hive.py                يطبع أحدث 10 إغلاقات لـ TSLA
│   ├── chart_prices.py              يرسم شبكة 2×2 من مخططات الإغلاق
│   └── start-stack.bat              تشغيل الحزمة بنقرة على Windows
│
├── tests/
│   ├── __init__.py
│   └── test_market_transform.py     مجموعة الاختبارات كاملة (unittest)
│
├── hadoop/config/                   تُركّب للقراءة فقط داخل Hadoop و Hive
│   ├── core-site.xml                fs.defaultFS + قواعد proxyuser
│   ├── hdfs-site.xml                النسخ، الصلاحيات، تفعيل WebHDFS
│   ├── hive-site.xml                محرك التنفيذ، مصادقة NOSASL
│   └── mapred-site.xml              MapReduce بالوضع المحلي (بدون YARN)
│
├── hive/
│   └── Dockerfile                   صورة Hive + مشغّل PostgreSQL JDBC
│
├── docs/
│   ├── hadoop-hive-airflow.md       دليل المفاهيم
│   ├── hadoop-hive-airflow-runbook.md  التشغيل / التحقق / الإيقاف / التصفير
│   ├── project-structure.md         خريطة المجلدات وأين تضع الملفات الجديدة
│   └── arabic-startup-guide.md      دليل التشغيل اليومي بالعربية
│
├── artifacts/charts/                مخرجات PNG المولّدة (مستثناة من git)
├── dags/                            فارغ وغير مستخدم — انظر القسم 14
│
├── docker-compose.yml               Hadoop + Hive (5 خدمات)
├── docker-compose.airflow.yml       Airflow (4 خدمات)
├── requirements.txt                 6 حزم Python مثبّتة الإصدار
├── .env                             مفتاحك الحقيقي (مستثنى من git)
├── .env.example                     قالب آمن (مرفوع)
├── .gitignore
├── README.md                        الدليل المرجعي الرئيسي
├── README101.md                     الدليل السردي الطويل (إنجليزي)
├── README101.ar.md                  الدليل السردي الطويل (عربي)
├── CHANGELOG.md                     سجل التغييرات
├── explain_full.md                  النسخة الإنجليزية من هذا الملف
└── explain_full.ar.md               هذا الملف
```

---

<a id="data-flow"></a>

## 6. تدفق البيانات، مرحلة مرحلة

نتابع رمزًا واحدًا، `IBM`، من الواجهة حتى المخطط.

### المرحلة 1 — JSON الخام من Alpha Vantage

`GET https://www.alphavantage.co/query?function=TIME_SERIES_DAILY&symbol=IBM&apikey=...`

```json
{
  "Meta Data": { "...": "..." },
  "Time Series (Daily)": {
    "2026-01-03": { "1. open": "12.0", "2. high": "13.5", "3. low": "11.5", "4. close": "13.0", "5. volume": "1000" },
    "2026-01-02": { "1. open": "10.0", "2. high": "11.0", "3. low": "9.5",  "4. close": "10.5", "5. volume": "900"  }
  }
}
```

ثلاث مشاكل في هذا الشكل: أسماء الحقول تحمل بادئات رقمية، و**كل القيم نصوص**، والتواريخ مفاتيح قاموس من الأحدث للأقدم بدل أن تكون عمودًا.

### المرحلة 2 — DataFrame منظّم

`normalize_daily_prices()` تعالج الثلاثة:

| symbol | price_date | open | high | low | close | volume |
| --- | --- | --- | --- | --- | --- | --- |
| IBM | 2026-01-02 | 10.0 | 11.0 | 9.5 | 10.5 | 900 |
| IBM | 2026-01-03 | 12.0 | 13.5 | 11.5 | 13.0 | 1000 |

قيم OHLC صارت `float`، و`volume` صار `int64`، والصفوف مرتّبة من الأقدم للأحدث، و`price_date` **نص** بصيغة `YYYY-MM-DD`.

وبجانبه يُبنى DataFrame ثانٍ صغير من قائمة الرموز الثابتة:

| symbol | company_name | sector |
| --- | --- | --- |
| GOOGL | Alphabet Inc. | Communication Services |
| IBM | International Business Machines | Technology |
| NVDA | NVIDIA Corporation | Technology |
| TSLA | Tesla, Inc. | Consumer Discretionary |

### المرحلة 3 — Parquet المحلي

تُدمج الرموز الأربعة وتُرتّب حسب `[symbol, price_date]`، ثم تُكتب على القرص:

```
<warehouse dir>/symbols/symbols.parquet
<warehouse dir>/prices/prices.parquet
```

المجلد **يُحذف ويُعاد إنشاؤه** أولًا — لا يُحفظ أي تاريخ.

- على جهازك، `<warehouse dir>` الافتراضي هو `data/warehouse/latest`.
- داخل حاوية Airflow هو `/tmp/market_warehouse/latest`.

### المرحلة 4 — HDFS

كل ملف يُرفع عبر WebHDFS إلى:

```
/warehouse/market/symbols/symbols.parquet
/warehouse/market/prices/prices.parquet
```

ومرة أخرى: كل مجلد هدف يُحذف بشكل تكراري أولًا، ثم يُعاد إنشاؤه، ثم يُملأ.

### المرحلة 5 — جداول Hive

يُخبَر Hive أن تلك المجلدات موجودة وما هي أعمدتها:

```sql
CREATE EXTERNAL TABLE market.prices (
    symbol STRING, price_date STRING,
    open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE,
    volume BIGINT
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/warehouse/market/prices'
```

لا تتحرك أي بيانات. Hive فقط يسجّل الربط في الـ metastore.

### المرحلة 6 — الاستهلاك

```sql
SELECT symbol, price_date, close FROM market.prices LIMIT 10;
```

…أو `python -m scripts.query_hive`، أو `python -m scripts.chart_prices` التي تنتج `artifacts/charts/all_symbols_close.png`.

---

<a id="code-walkthrough"></a>

## 7. شرح الكود، دالة دالة

مرتّب حسب تدفق البيانات لا حسب الأبجدية — هذا هو الترتيب الذي ينفَّذ به الكود فعليًا.

### 7.1 `market_pipeline/symbols_config.py` — المصدر الوحيد للحقيقة

```python
SYMBOLS = [
    {"symbol": "IBM",   "company_name": "International Business Machines", "sector": "Technology"},
    {"symbol": "GOOGL", "company_name": "Alphabet Inc.",                   "sector": "Communication Services"},
    {"symbol": "TSLA",  "company_name": "Tesla, Inc.",                     "sector": "Consumer Discretionary"},
    {"symbol": "NVDA",  "company_name": "NVIDIA Corporation",              "sector": "Technology"},
]

TICKERS = [s["symbol"] for s in SYMBOLS]
```

اثنا عشر سطرًا، بلا دوال، وهو أهم ملف في المستودع. سبع وحدات أخرى تستورد منه.

التفصيل المهم: `TICKERS` **مشتقّة** من `SYMBOLS` وليست مكتوبة بشكل منفصل. وهذا يجعل انحراف القائمتين عن بعضهما مستحيلًا بنيويًا. لإضافة رمز جديد تعدّل مكانًا واحدًا فقط.

تعليقات هذا الملف بالعربية. وهذا مقصود ويجب الحفاظ عليه.

### 7.2 `market_pipeline/symbols_dataset.py` — الجدول المرجعي

**`get_symbols_dataframe(symbols=None, tickers=None)`**

تبني DataFrame بيانات الشركات، مع فرض ترتيب الأعمدة عبر `SYMBOL_COLUMNS = ["symbol", "company_name", "sector"]`.

منطق تحديد الرموز في الأسطر 12–16 يبدو معقّدًا لكنه يرمّز قاعدة واضحة:

| `symbols` | `tickers` | الرموز المستخدمة |
| --- | --- | --- |
| `None` | `None` | `TICKERS` العام |
| قائمة مخصّصة | `None` | كل رمز في قائمة المستدعي نفسها |
| أي منهما | قائمة صريحة | القائمة الصريحة بالضبط |

ثم تتحقق. إذا طلبت رمزًا لا يملك صف بيانات، ترفع خطأً بدل أن ترجع صفوفًا أقل بصمت:

```python
raise ValueError("Missing symbol metadata for requested tickers: AAPL")
```

هذا اختيار متعمّد للفشل الصريح. جدول ناقص بصمت سينتج مخططًا بخط مفقود دون أي تفسير.

وأخيرًا تصفّي حسب الرموز المطلوبة، وترتّب حسب الرمز، وتعيد ضبط الفهرس.

**`setup_symbols(symbols=None, tickers=None)`** — نفس الشيء، لكنها تطبع كل صف بأعمدة محاذاة. تشغيل `python -m market_pipeline.symbols_dataset` ينفّذها، ولا يحتاج **شبكة ولا Docker** — أرخص اختبار ممكن للتأكد من أن الحزمة تُستورد بشكل صحيح.

### 7.3 `market_pipeline/extract.py` — الملف الوحيد الذي يلمس الإنترنت

**`get_api_key(api_key=None)`** — ترتيب البحث: وسيط صريح ← متغيّر البيئة `ALPHAVANTAGE_API_KEY` ← رفع `RuntimeError`. لا يوجد **إطلاقًا** رجوع إلى ملف `config.py` محلي، وهناك اختبار يفرض هذا الغياب عبر حقن وحدة `config` وهمية والتأكد من أن الخطأ ما زال يُرفع. هذا يمنع عادة قديمة — حفظ المفاتيح في ملف Python — من الرجوع.

**`empty_prices_frame()`** — ترجع DataFrame فارغًا بالأعمدة الصحيحة. وجود قيمة "لا شيء" واحدة معيارية يعني أن `pd.concat` لاحقًا لن ينكسر أبدًا بسبب اختلاف الأعمدة.

**`normalize_daily_prices(symbol, daily)`** — قلب التحويل، وأكثر دالة مغطاة بالاختبارات في المشروع:

1. `pd.DataFrame.from_dict(daily, orient="index")` — التواريخ تصبح الفهرس.
2. إعادة تسمية `"1. open"` ← `open`، والأربعة الباقية.
3. التأكد من نجاة الحقول الخمسة؛ وإلا `RuntimeError(f"[{symbol}] missing price fields: ...")`.
4. `astype` — OHLC إلى `float`، و volume إلى `int64`. بعد هذا السطر لا يبقى أي نص.
5. `pd.to_datetime(df.index)` ثم `sort_index()` — الأقدم أولًا.
6. إضافة عمود `symbol` و `price_date` كنص بصيغة `%Y-%m-%d`.
7. إرجاع `df[PRICE_COLUMNS].reset_index(drop=True)` — ترتيب أعمدة ثابت وفهرس نظيف.

**`fetch_daily_prices(symbol, api_key=None, fail_on_missing=False)`** — طلب HTTP GET واحد بمهلة 10 ثوانٍ و`raise_for_status()`. إذا لم تحتوِ الاستجابة على مفتاح `"Time Series (Daily)"` — وهذا شكل رسالة تجاوز حد المعدّل أو رمز خاطئ — يعتمد السلوك على الراية:

- `fail_on_missing=True` ← ترفع خطأً. الـ DAG يستخدم هذا، لأن جدولًا فارغًا بصمت أسوأ من مهمة حمراء.
- `fail_on_missing=False` ← تطبع الرسالة وترجع إطارًا فارغًا. مريح عند التجريب اليدوي.

**`fetch_prices_for_tickers(tickers=None, api_key=None, sleep_seconds=2, fail_on_missing=False)`** — تدور على الرموز وتدمج النتائج. الانتظار محروس بـ `index < len(ticker_list) - 1`، فينتظر *بين* الطلبات لا بعد آخر واحد — بلا انتظار بلا فائدة في النهاية. تمرير `tickers=[]` لا ينتج أي طلب HTTP، وهذا يتحقق منه اختبار.

**`run_extract(...)`** — غلاف رفيع يضيف طباعة إجمالي الصفوف. موجود ليعطي `python -m market_pipeline.extract` مخرجًا مفيدًا.

### 7.4 `market_pipeline/warehouse.py` — البناء والحفظ

**`write_local_warehouse(symbols_df, prices_df, output_dir=None)`**

تحديد المجلد: وسيط صريح ← متغيّر البيئة `MARKET_LOCAL_WAREHOUSE_DIR` ← `data/warehouse/latest`.

ثم السطر الذي يجب الانتباه له:

```python
if output_dir.exists():
    shutil.rmtree(output_dir)
```

**كل تشغيل يمسح مجلد المخرجات بالكامل.** لا إضافة ولا تاريخ. إذا وجّهت `MARKET_LOCAL_WAREHOUSE_DIR` إلى مجلد يحتوي شيئًا تهتم به، فسيُحذف.

ثم تنشئ `symbols/` و `prices/`، وتكتب ملفي Parquet بـ `index=False`، وترجع:

```python
{"base_dir": ..., "symbols_file": ..., "prices_file": ...}
```

هذا القاموس عقد حقيقي: هو ما يمرّره الـ DAG بين المهام عبر XCom، وهو بالضبط ما تتوقّعه `upload_market_warehouse` كمدخل.

**`build_market_datasets(...)`** — تبني إطار الرموز، وتحدّد قائمة الرموز بنفس قواعد القسم 7.2، وتجلب الأسعار، ثم ترتّب حسب `["symbol", "price_date"]` ليُكتب ملف Parquet بترتيب متوقّع.

**`build_and_write_local_warehouse(output_dir=None, **kwargs)`** — بناء ثم كتابة. هذه هي الدالة الوحيدة التي يستدعيها الـ DAG.

### 7.5 `market_pipeline/hdfs_client.py` — التخاطب مع HDFS عبر HTTP عادي

تستخدم هذه الوحدة **WebHDFS**، وهي واجهة REST الخاصة بـ HDFS، بدل مكتبة عميل Hadoop. وهذا اختيار متعمّد: لا JVM، ولا تثبيت Hadoop، ولا اعتماديات أصلية على جانب العميل — فقط `requests`.

**`class WebHdfsClient`**

- `__init__` — الرابط الأساسي من الوسيط ← `HDFS_WEBHDFS_URL` ← `http://localhost:9870/webhdfs/v1`؛ والمستخدم من الوسيط ← `HDFS_USER` ← `airflow`.
- `_url(path, params)` — توحّد المسار بشرطة مائلة واحدة في البداية، وترمّز المسار، وتبني سلسلة الاستعلام بحيث يأتي `user.name` أولًا. هناك اختبار يتحقق من النص الناتج بالضبط.
- `_request(...)` — أي حالة ≥ 400 تتحوّل إلى `RuntimeError` مع جسم الاستجابة مرفقًا، لتكون الأخطاء مقروءة في سجلات Airflow.
- `mkdirs(path)` — `PUT ?op=MKDIRS`.
- `delete(path, recursive=True, missing_ok=True)` — `DELETE ?op=DELETE&recursive=true`. الحالة `404` مع `missing_ok` ترجع `{"boolean": False}` بدل رفع خطأ، مما يجعل "احذف إن وُجد" سطرًا واحدًا.

**`upload_file(local_path, hdfs_path, overwrite=True)`** — الجزء الذي يستحق الفهم، لأن الكتابة في WebHDFS تحتاج **طلبين** HTTP:

1. `PUT` إلى الـ NameNode بـ `op=CREATE` و `allow_redirects=False`. الـ NameNode لا يستقبل البايتات. يرد بـ **307 Temporary Redirect** مع ترويسة `Location` تسمّي الـ DataNode الذي يجب أن يستقبلها. أي شيء غير 307 يُعتبر فشلًا.
2. `PUT` مقبض الملف إلى رابط `Location` ذاك مع `Content-Type: application/octet-stream`. النجاح هو `200` أو `201`.

الطلب الثاني لا يعيد إضافة `user.name` عمدًا — رابط إعادة التوجيه يحمل أصلًا كل معامل يحتاجه الـ DataNode.

**`upload_market_warehouse(local_paths, client=None)`** — نقطة دخول الـ DAG. تنشئ `/warehouse/market`، ثم لكل من `symbols` و `prices` تنفّذ **حذف ← إنشاء مجلد ← رفع**. المعامل `client=None` موجود ليتمكّن الاختبار من حقن `Mock` والتحقق من ترتيب الاستدعاءات بالضبط.

### 7.6 `market_pipeline/hive_client.py` — الـ DDL والتحقق

**`get_hive_connection(host=None, port=None, username=None, auth=None)`**

```python
def get_hive_connection(...):
    from pyhive import hive     # يُستورد داخل الدالة، عن قصد
```

هذا الاستيراد المؤجّل له سبب حقيقي: تثبيت PyHive و Thrift على Windows مزعج. إبقاء الاستيراد داخل الدالة يعني أن الوحدة — وبالتالي مجموعة الاختبارات كاملة — تُستورد بنجاح على جهاز لا يملك PyHive. أنت تدفع ثمن الاعتمادية فقط عندما تفتح اتصالًا فعليًا.

القيم الافتراضية: `localhost:10000`، المستخدم `airflow`، المصادقة `NOSASL`، وكلها قابلة للتجاوز عبر `HIVE_HOST` و `HIVE_PORT` و `HIVE_USERNAME` و `HIVE_AUTH`.

**`execute_statements(statements)`** — اتصال واحد، مؤشّر واحد، تنفيذ الجمل بالتسلسل، وإغلاق الاتصال في كتلة `finally` ليُغلق حتى عند الفشل.

**`create_market_tables()`** — تقرأ `HIVE_MARKET_HDFS_URI` وتنفّذ خمس جمل: إنشاء قاعدة `market`، ثم لكل جدول `DROP TABLE IF EXISTS` يتبعها `CREATE EXTERNAL TABLE ... STORED AS PARQUET LOCATION '...'`.

الحذف آمن تحديدًا لأن الجداول **خارجية** — Hive ينسى التعريف، وملفات Parquet في HDFS لا تُمسّ.

**`validate_market_tables(tickers=None)`** — بوابة الجودة.

```python
if not expected:
    return {}          # قائمة رموز فارغة ← لا تفتح اتصالًا أصلًا
```

وإلا فإنها تنفّذ استعلام `GROUP BY` واحدًا، وتبني `{symbol: count}`، وترفع `RuntimeError(f"Missing Hive prices for: ...")` إذا كان أي رمز متوقّع بصفر صفوف. وترجع قاموس الأعداد ليطبعه الـ DAG.

هذه بوابة *ضعيفة* — تتحقق فقط من "أكثر من صفر صف". انظر القسم 14.

### 7.7 `airflow/dags/market_prices_dag.py` — التنسيق

**تهيئة `sys.path`** (الأسطر 9–11):

```python
PROJECT_ROOT = Path("/opt/airflow/project")
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
```

المستودع كله مركّب داخل الحاوية على `/opt/airflow/project`. هذا يجعل `import market_pipeline` يعمل حتى لو لم يُضبط `PYTHONPATH`. ملف compose يضبط `PYTHONPATH` أيضًا، فهذا احتياط مزدوج — لكنه يجعل ملف الـ DAG مكتفيًا بذاته.

**`get_alpha_vantage_key()`** — تقرأ **Variable** من Airflow أولًا، مع الرجوع إلى متغيّر البيئة. فمتغيّر مضبوط في الواجهة يتجاوز `.env`، وهذا النمط القياسي في Airflow لتدوير مفتاح دون تعديل ملفات.

**مزخرف `@dag`:**

| الإعداد | القيمة | ماذا يعني |
| --- | --- | --- |
| `dag_id` | `market_daily_prices` | الاسم الذي تراه في الواجهة |
| `start_date` | `datetime(2026, 1, 1)` | مرساة الجدولة |
| `schedule` | `@daily` | مرة كل يوم |
| `catchup` | `False` | **لا** تعوّض كل يوم منذ تاريخ البداية |
| `max_active_runs` | `1` | لا تشغيلان معًا أبدًا — مهم، لأن كل تشغيل يمسح ويستبدل |
| `retries` | `2`، بفارق دقيقتين | ينجو من عطل مؤقت في الشبكة أو الواجهة |
| `tags` | `market`, `hadoop`, `hive` | للتصفية في الواجهة |

**المهام الأربع:**

| # | المهمة | ماذا تفعل | تستقبل ← ترجع |
| --- | --- | --- | --- |
| 1 | `fetch_transform_write_parquet` | `build_and_write_local_warehouse(sleep_seconds=15, fail_on_missing=True)` | — ← قاموس المسارات المحلية |
| 2 | `upload_parquet_to_hdfs` | `upload_market_warehouse(local_paths)` | المسارات المحلية ← قاموس مسارات HDFS |
| 3 | `create_hive_market_tables` | `create_market_tables()` | مسارات HDFS (للترتيب فقط) ← `None` |
| 4 | `validate_hive_prices` | `validate_market_tables(TICKERS)` وطباعة الأعداد | — ← قاموس الأعداد |

القيم المنقولة بين المهام تمرّ عبر **XCom**، وهو مخزن مفتاح-قيمة صغير في Airflow مدعوم بقاعدة PostgreSQL الخاصة به.

المهمة 3 تأخذ معاملًا اسمه `_hdfs_paths` لا تقرأه أبدًا. الشرطة السفلية في البداية تشير إلى ذلك: الوسيط موجود فقط لإنشاء حافة الاعتمادية، حتى يعرف Airflow أن المهمة 3 يجب أن تنتظر المهمة 2.

المهمة 4 لا تعتمد على المهمة 3 في البيانات إطلاقًا، لذا تُعلَن الحافة صراحة:

```python
tables_ready >> validate_hive_prices()
```

**اختلاف يستحق الحفظ.** الـ DAG يعمل بصرامة أعلى وبطء أكبر من القيم الافتراضية للمكتبة:

| المعامل | افتراضي المكتبة | قيمة الـ DAG | لماذا |
| --- | --- | --- | --- |
| `sleep_seconds` | `2` | `15` | الطبقة المجانية في Alpha Vantage تحدّ المعدّل بقوة |
| `fail_on_missing` | `False` | `True` | التشغيل المجدول يجب أن يفشل بوضوح لا أن يكتب جدولًا فارغًا بصمت |

السطر الأخير، `market_daily_prices()`، مطلوب — بدون استدعاء الدالة المزخرفة لن يسجّل Airflow الـ DAG أبدًا.

### 7.8 `scripts/query_hive.py`

**`fetch_recent_prices(symbol="TSLA", limit=10)`**

حارسان أولًا: `symbol` يجب أن يكون ضمن `TICKERS`، و`limit` يجب أن يكون موجبًا.

ثم **استعلامان منفصلان** — اسم الشركة من `market.symbols`، ثم صفوف الأسعار من `market.prices` — والدمج والترتيب يحدثان **في Python**:

```python
price_rows = sorted(cur.fetchall(), key=lambda row: row[0], reverse=True)
```

لماذا لا `JOIN ... ORDER BY ... LIMIT` واحد؟ لأن Hive هنا يعمل بمحرك `mr` في الوضع المحلي. `JOIN` مع `ORDER BY` يولّد مهام MapReduce بطيئة وهشّة على إعداد بعقدة واحدة. مع بضع مئات من الصفوف، الترتيب في Python فوري وموثوق. ومجموعة الاختبارات تثبّت هذا بالتحقق من أن كلمة `JOIN` لا تظهر أبدًا في أي SQL منفَّذ.

ملاحظة واحدة: الـ SQL يستخدم f-string لإدراج `symbol`. وهو آمن **اليوم** بسبب قائمة السماح `symbol in TICKERS` الموجودة فوقه مباشرة. لكن إذا خُفّف ذلك الحارس يومًا، تصبح هذه نقطة حقن.

### 7.9 `scripts/chart_prices.py`

**`load_prices()`** — استعلام واحد، `SELECT symbol, price_date, close FROM market.prices ORDER BY symbol, price_date`، إلى DataFrame.

**`build_chart(output_file=DEFAULT_CHART_OUTPUT)`** — ترفع `RuntimeError("Hive table market.prices has no rows.")` عند المدخل الفارغ بدل حفظ صورة بيضاء. ثم تبني الشبكة:

```python
rows = 2
cols = max(2, (len(TICKERS) + 1) // 2)
```

لأربعة رموز يعطي هذا 2×2. ترسم خط إغلاق واحدًا لكل رمز مع عنوان وتسميات محاور وشبكة وتواريخ مائلة 45°، وتطفئ أي محاور غير مستخدمة، وتنشئ المجلد الأب، ثم تحفظ.

`DEFAULT_CHART_OUTPUT` هو `Path("artifacts/charts/all_symbols_close.png")` — **نسبةً إلى مجلدك الحالي**، فشغّل هذا من جذر المستودع وإلا هبطت الصورة في مكان غير متوقّع.

### 7.10 `tests/test_market_transform.py`

407 سطرًا، بمكتبة `unittest` القياسية (**ليس pytest**)، تُشغَّل بـ `python -m unittest`. تضبط `MPLBACKEND=Agg` عند الاستيراد حتى لا يحاول Matplotlib فتح نافذة. كل اختبار يستخدم mocks ومجلدات مؤقتة — **بلا شبكة، وبلا Docker، وبلا Hive**.

| الصنف | ماذا يثبّت |
| --- | --- |
| `MarketTransformTests` | ترتيب الأعمدة، الترتيب الزمني، volume صحيح؛ تصفية الرموز وترتيبها؛ نص رابط WebHDFS بالضبط |
| `ApiKeyResolutionTests` | المفتاح الصريح يتقدّم على البيئة؛ البيئة تُستخدم؛ ولا رجوع لوحدة `config` قديمة |
| `TickerSemanticsTests` | القيم الافتراضية تُستخدم *فقط* عندما `tickers is None`؛ `tickers=[]` لا ينتج أي طلب؛ البيانات الناقصة ترفع خطأ؛ الرموز المخصّصة تُحلّ صحيحًا |
| `WarehouseAndHiveTests` | `write_local_warehouse` تحذف الملفات القديمة وترجع القاموس ثلاثي المفاتيح؛ الرموز الفارغة لا تفتح اتصال Hive؛ ترتيب استدعاءات mkdirs/delete/upload بالضبط؛ الرموز المفقودة ترفع خطأ والاتصال يُغلق رغم ذلك |
| `ChartTests` | المسار الافتراضي تحت `artifacts/charts`؛ تُكتب الصورة بلا واجهة رسومية؛ النتائج الفارغة ترفع خطأ |
| `QueryHiveTests` | الترتيب في Python يعطي الأحدث أولًا؛ **لا `JOIN` في أي SQL**؛ `limit` غير الموجب مرفوض |

**ما هو غير مغطّى:** سلوك HTTP في `fetch_daily_prices` (المهلة، `raise_for_status`، فرع تجاوز المعدّل)، وتدفق إعادة التوجيه 307 في `upload_file`، ومسار 404 في `delete`، ونص الـ DDL في `create_market_tables`، ولا يوجد اختبار لاستيراد الـ DAG ولا اختبار شامل من الطرف للطرف.

---

<a id="infrastructure"></a>

## 8. شرح البنية التحتية

### 8.1 `docker-compose.yml` — Hadoop و Hive

| الخدمة | الصورة | المنافذ (مضيف:حاوية) |
| --- | --- | --- |
| `hadoop-storage-init` | `apache/hadoop:3.5.0` | — (تعمل مرة وتخرج) |
| `namenode` | `apache/hadoop:3.5.0` | `9870:9870`، `8020:8020` |
| `datanode` | `apache/hadoop:3.5.0` | لا شيء |
| `hive-metastore-db` | `postgres:16` | لا شيء |
| `hive-metastore` | مبنية من `./hive` | `9083:9083` |
| `hiveserver2` | `apache/hive:4.2.0` | `10000:10000`، `10002:10002` |

**`hadoop-storage-init`** إصلاح، لا ميزة. Docker ينشئ جذور الوحدات المسمّاة مملوكة لـ `root`، وهذا منع خدمات Hadoop غير الجذرية من الكتابة. هذه الحاوية أحادية التشغيل تنفّذ `chown -R 1001:100` على مجلدي البيانات ثم تخرج. وكلتا خدمتي Hadoop تنتظران `condition: service_completed_successfully`. ظهورها بحالة **`Exited (0)`** في `docker compose ps -a` **طبيعي وصحيح**.

**`namenode`** يهيّئ نفسه عند أول إقلاع فقط:

```bash
if [ ! -d /hadoop/dfs/name/current ]; then hdfs namenode -format -force -nonInteractive; fi
hdfs namenode
```

هذا الحارس هو ما يجعل إعادة التشغيل غير مدمّرة.

**`hive-metastore`** مبنية من Dockerfile محلي بدل سحبها جاهزة، وموسومة `quant-pipeline-hive-metastore:4.2.0-postgresql-42.7.8` — الوسم يسجّل الإصدارين اللذين يدمجهما. وبيانات اعتماد قاعدتها تُمرَّر كخيارات JDO عبر `SERVICE_OPTS`.

**`hiveserver2`** يضبط `IS_RESUME: "true"`، ما يخبره ألا يعيد تهيئة مخطط الـ metastore، ويشير إلى `thrift://hive-metastore:9083`.

ثلاث وحدات مسمّاة تحفظ الحالة: `hadoop_namenode` و `hadoop_datanode` و `hive_metastore_db`.

### 8.2 `docker-compose.airflow.yml` — Airflow

يستخدم مرساة YAML، `x-airflow-common: &airflow-common`، فتتشارك خدمات Airflow الثلاث إعداد بناء واحدًا وكتلة بيئة واحدة وقائمة وحدات واحدة وقائمة اعتماديات واحدة. تعدّلها مرة، فتتبعها الثلاث.

| الخدمة | الأمر | المنفذ |
| --- | --- | --- |
| `airflow-postgres` | (صورة postgres) | لا شيء |
| `airflow-init` | `airflow db migrate` + `airflow users create` | لا شيء |
| `airflow-webserver` | `webserver` | `8080:8080` |
| `airflow-scheduler` | `scheduler` | لا شيء |

ثلاثة تركيبات مشتركة مهمة:

- `./airflow/dags → /opt/airflow/dags` — **ولهذا فإن `airflow/dags/` هو مجلد الـ DAG الحقيقي.**
- `./ → /opt/airflow/project` — المستودع كله، ليصبح `market_pipeline` قابلًا للاستيراد وتعديلاتك فعّالة دون إعادة بناء.
- `airflow_logs → /opt/airflow/logs` — السجلات تعيش في وحدة تخزين، لا على قرصك.

`airflow-init` تنهي أمر إنشاء المستخدم بـ `|| true` حتى لا تفشل إعادة تشغيل الحزمة عندما يكون المستخدم موجودًا. والمقايضة: الفشل *الحقيقي* يُبتلع أيضًا.

`user: "${AIRFLOW_UID:-50000}:0"` يضبط مستخدم الحاوية؛ و`AIRFLOW_UID` يأتي من `.env`.

### 8.3 ملفا Dockerfile

**`airflow/Dockerfile`** — أربعة أسطر: ابدأ من `apache/airflow:2.10.5-python3.12`، انسخ `requirements.txt`، ثم `pip install`. ولهذا يكون سياق البناء في compose هو جذر المستودع لا مجلد `airflow/`.

**`hive/Dockerfile`** — موجود لسبب واحد: صورة Hive الرسمية **لا تحتوي مشغّل PostgreSQL JDBC**، فلا يستطيع الـ metastore الوصول إلى قاعدته. هذا الملف يضيفه، ويفعل ذلك بعناية:

```dockerfile
ARG POSTGRESQL_JDBC_VERSION=42.7.8
ARG POSTGRESQL_JDBC_SHA256=2a32a9dcbc42d67a50ad3a0de5efd102c8d2be46720045f2cbd6689f160ab7c7
```

ينزّل الـ JAR من Maven Central ويتحقق منه بـ `sha256sum --check`. فإذا قدّم Maven Central يومًا ملفًا مختلفًا، يفشل البناء بدل تشغيل JAR غير موثّق بصمت. هذه نظافة جيدة لسلسلة التوريد وتستحق النسخ في مشاريع أخرى.

### 8.4 `hadoop/config/` — أربعة ملفات، والإعداد المهم في كل واحد

**`core-site.xml`** — `fs.defaultFS=hdfs://namenode:8020` يخبر كل مكوّنات Hadoop أين يوجد نظام الملفات. ومدخلات `proxyuser` تسمح لـ `airflow` و `hive` بالتصرّف نيابةً عن مستخدمين آخرين، وهذا ما يجعل معامل `user.name` في WebHDFS يعمل.

**`hdfs-site.xml`**

| الخاصية | القيمة | لماذا |
| --- | --- | --- |
| `dfs.replication` | `1` | DataNode واحد — طلب 3 نسخ سينتج تحذيرًا دائمًا |
| `dfs.permissions.enabled` | `false` | يعطّل فحص صلاحيات HDFS. مقبول محليًا، و**ممنوع** في الإنتاج |
| `dfs.webhdfs.enabled` | `true` | **مطلوب** — بدونه تفشل وحدة `hdfs_client.py` كاملة |
| `dfs.namenode.datanode.registration.ip-hostname-check` | `false` | عناوين الحاويات غير مستقرة؛ هذا يتفادى فشل التسجيل |

**`hive-site.xml`**

| الخاصية | القيمة | لماذا |
| --- | --- | --- |
| `hive.execution.engine` | `mr` | MapReduce الكلاسيكي. بطيء، لكن بلا Tez أو Spark للتثبيت |
| `hive.server2.authentication` | `NOSASL` | بلا مصادقة — يجب أن يطابق `HIVE_AUTH=NOSASL` عند العميل وإلا تعلّقت الاتصالات |

**`mapred-site.xml`** — `mapreduce.framework.name=local` يشغّل MapReduce داخل عملية Hive نفسها. بلا YARN، بلا ResourceManager، بلا NodeManager. خدمتان أقل، وهو الصحيح لهذا الحجم من البيانات.

---

<a id="configuration"></a>

## 9. الإعدادات ومتغيرات البيئة

| المتغيّر | من يقرأه | الافتراضي محليًا | داخل حاويات Airflow |
| --- | --- | --- | --- |
| `ALPHAVANTAGE_API_KEY` | `extract.get_api_key` والـ DAG | لا شيء — **مطلوب** | من `.env`؛ ومتغيّر Airflow يتجاوزه |
| `MARKET_LOCAL_WAREHOUSE_DIR` | `warehouse.py` | `data/warehouse/latest` | `/tmp/market_warehouse/latest` |
| `HDFS_WEBHDFS_URL` | `hdfs_client.py` | `http://localhost:9870/webhdfs/v1` | `http://namenode:9870/webhdfs/v1` |
| `HDFS_USER` | `hdfs_client.py` | `airflow` | `airflow` |
| `HIVE_HOST` | `hive_client.py` | `localhost` | `hiveserver2` |
| `HIVE_PORT` | `hive_client.py` | `10000` | `10000` |
| `HIVE_USERNAME` | `hive_client.py` | `airflow` | `airflow` |
| `HIVE_AUTH` | `hive_client.py` | `NOSASL` | `NOSASL` |
| `HIVE_MARKET_HDFS_URI` | `hive_client.py` | `hdfs://namenode:8020/warehouse/market` | نفسه |
| `AIRFLOW_UID` | compose فقط | `50000` | معرّف مستخدم الحاوية |
| `MPLBACKEND` | تضبطه وحدة الاختبارات إلى `Agg` | — | — |

النمط ثابت في كل المشروع: **وسيط صريح للدالة ← متغيّر بيئة ← قيمة افتراضية مكتوبة في الكود.** كل وحدة تتبعه، ما يعني أنك تستطيع تجاوز أي سلوك دون تعديل الكود، ومع ذلك يعمل الكود بصفر إعدادات.

---

<a id="secrets"></a>

## 10. الأسرار

في هذا المشروع سرّ حقيقي واحد فقط: مفتاح Alpha Vantage.

**`.env.example`** — مرفوع، آمن، قالب:

```
ALPHAVANTAGE_API_KEY=your_real_key_here
AIRFLOW_UID=50000
HDFS_USER=airflow
```

**`.env`** — قيمك الحقيقية. مستثنى من git بثلاث قواعد تعمل معًا:

```gitignore
.env
.env.*
!.env.example
```

السطر الثالث هو المهم — يعيد تضمين القالب الذي كان السطر الثاني سيستثنيه.

**تم التحقق:** المفتاح لم يُرفع إطلاقًا إلى تاريخ git لهذا المستودع.

**ليست أسرارًا، لكنها بيانات اعتماد مكتوبة في الكود** ويجب أن تعرفها: دخول واجهة Airflow هو `airflow`/`airflow`، وقاعدة PostgreSQL لـ Airflow هي `airflow`/`airflow`، وقاعدة metastore الخاصة بـ Hive هي `hive`/`hive`، تُمرَّر بنص واضح عبر `SERVICE_OPTS`. كلها مقبولة لحزمة محلية مرتبطة بـ `localhost`. ولا واحدة منها مقبولة على شبكة.

**بيانات الأدوات المحلية.** يستثني `.gitignore` أيضًا `.agents/` و `.claude/` و `.codex/` و `.openai/`. فملفات إعدادات المحرّرات والوكلاء طريق شائع لوصول اعتماد إلى commit بالخطأ، ولذلك تُحجب على مستوى المستودع بدل الاعتماد على ملف الاستثناء العام لأي جهاز.

---

<a id="how-to-run"></a>

## 11. كيف تشغّله

كل الأوامر بـ PowerShell، تُنفَّذ من جذر المستودع.

### 11.1 المتطلبات

- Docker Desktop، يعمل.
- حوالي 8 غيغابايت من الذاكرة متاحة لـ Docker.
- هذه المنافذ متاحة:

| المنفذ | الخدمة |
| --- | --- |
| `8080` | واجهة Airflow |
| `9870` | واجهة HDFS NameNode + WebHDFS |
| `8020` | HDFS RPC |
| `9083` | Hive metastore |
| `10000` | HiveServer2 SQL |
| `10002` | واجهة حالة HiveServer2 |

### 11.2 الإعداد لأول مرة

```powershell
Copy-Item .env.example .env
```

افتح `.env` واستبدل `your_real_key_here` بمفتاح حقيقي من <https://www.alphavantage.co/support/#api-key>.

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d --build
```

التشغيل الأول يسحب عدة غيغابايتات من الصور ويبني اثنتين منها. امنحه 10–15 دقيقة.

### 11.3 التشغيل اليومي

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d
```

أو انقر نقرًا مزدوجًا على `scripts\start-stack.bat` (ملاحظة: يمرّر `--build` دائمًا، فهو أبطأ).

### 11.4 فحص الحالة

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml ps -a
```

ظهور `hadoop-storage-init` و `airflow-init` بحالة **`Exited (0)`** متوقّع — فهما حاويتا إعداد تعملان مرة واحدة.

### 11.5 تشغيل الخط

1. افتح <http://localhost:8080>، وسجّل الدخول بـ `airflow` / `airflow`.
2. ابحث عن `market_daily_prices`. هو **متوقف افتراضيًا** — فعّله بالمفتاح.
3. اضغط **Trigger DAG**.
4. راقب عرض Grid حتى تصبح المهام الأربع خضراء. توقّع دقيقة تقريبًا، أغلبها 45 ثانية من الانتظار المتعمّد بسبب حدود المعدّل.

### 11.6 التحقق من وصول البيانات

```powershell
# الملفات في HDFS
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec namenode hdfs dfs -ls -R /warehouse/market

# Hive يعرف الجداول
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec hiveserver2 beeline -u "jdbc:hive2://localhost:10000" -e "SHOW TABLES IN market;"

# صفوف حقيقية ترجع
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec hiveserver2 beeline -u "jdbc:hive2://localhost:10000" -e "SELECT symbol, price_date, close FROM market.prices LIMIT 10;"
```

واجهات ويب مفيدة: HDFS على <http://localhost:9870>، وحالة HiveServer2 على <http://localhost:10002>.

### 11.7 Python محليًا

قيد الإصدار حقيقي: **Python 3.11 أو 3.12 فقط.** الحزمة `pyarrow==16.1.0` لا تملك بناءً لـ Python 3.13.

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

```powershell
# الاختبارات — بلا شبكة وبلا Docker
.\.venv\Scripts\python.exe -m unittest

# ملفات compose صالحة
docker compose -f docker-compose.yml -f docker-compose.airflow.yml config --quiet

# الحزمة تُستورد بشكل صحيح — بلا شبكة وبلا Docker
.\.venv\Scripts\python.exe -m market_pipeline.symbols_dataset

# الجلب فقط — يحتاج شبكة ومفتاحًا، بلا Docker
$env:ALPHAVANTAGE_API_KEY = "your_real_key_here"
.\.venv\Scripts\python.exe -m market_pipeline.extract

# الجلب + كتابة Parquet محليًا — بلا رفع إلى HDFS
.\.venv\Scripts\python.exe -m market_pipeline.warehouse

# القراءة من Hive — تحتاج الحزمة تعمل
.\.venv\Scripts\python.exe -m scripts.query_hive
.\.venv\Scripts\python.exe -m scripts.chart_prices
```

### 11.8 الإيقاف والتصفير

```powershell
# إيقاف مع الاحتفاظ بكل البيانات
docker compose -f docker-compose.yml -f docker-compose.airflow.yml down

# إيقاف وتدمير كل شيء: ملفات HDFS، بيانات Hive الوصفية، تاريخ Airflow، السجلات
docker compose -f docker-compose.yml -f docker-compose.airflow.yml down -v
```

`down -v` هو التصفير الكامل. وهو غير قابل للاسترجاع — الـ NameNode يعيد التهيئة عند الإقلاع التالي.

---

<a id="output-schemas"></a>

## 12. مخططات الجداول

### `market.symbols`

الموقع: `hdfs://namenode:8020/warehouse/market/symbols`

| العمود | نوع Hive | مثال |
| --- | --- | --- |
| `symbol` | `STRING` | `IBM` |
| `company_name` | `STRING` | `International Business Machines` |
| `sector` | `STRING` | `Technology` |

أربعة صفوف، صف لكل رمز. بيانات مرجعية خالصة، مصدرها `symbols_config.py` — لا تلمس الواجهة إطلاقًا.

### `market.prices`

الموقع: `hdfs://namenode:8020/warehouse/market/prices`

| العمود | نوع Hive | ملاحظات |
| --- | --- | --- |
| `symbol` | `STRING` | يرتبط بـ `market.symbols.symbol` |
| `price_date` | `STRING` | `YYYY-MM-DD` — نص، لا `DATE`. انظر القسم 13 |
| `open` | `DOUBLE` | |
| `high` | `DOUBLE` | |
| `low` | `DOUBLE` | |
| `close` | `DOUBLE` | |
| `volume` | `BIGINT` | عدد الأسهم المتداولة |

تقريبًا 100 يوم تداول × 4 رموز ≈ 400 صف، تُستبدل بالكامل في كل تشغيل.

---

<a id="design-decisions"></a>

## 13. القرارات التصميمية وأسبابها

**`price_date` نص `STRING` وليس `DATE`.**
صيغة `YYYY-MM-DD` تُرتَّب صحيحًا كنص، فيبقى `ORDER BY price_date` يعمل. كما أنها تتفادى تحويلات المناطق الزمنية التي قد تزحزح التاريخ يومًا بصمت وهو ينتقل من pandas إلى Parquet إلى Hive. والتكلفة: دوال التاريخ في Hive تحتاج تحويلًا صريحًا.

**كل تشغيل يستبدل كل شيء.**
ثلاث طبقات كلها تستبدل كليًا: `shutil.rmtree` محليًا، و`DELETE` تكراري في HDFS، و`DROP TABLE` في Hive. فالخط بذلك *مُتَماثِل* (idempotent) — تشغيله مرتين يعطي نفس نتيجة تشغيله مرة، وهو بالضبط ما تريده من مهمة مجدولة. والتكلفة أنه لا يُحفظ تاريخ، وأن الاستبدال **غير ذرّي**: بين الحذف والرفع توجد فترة قصيرة يشير فيها جدول Hive إلى مجلد فارغ.

**استعلامان بدل `JOIN`.**
Hive هنا يشغّل `mr` في الوضع المحلي. و`JOIN` مع `ORDER BY` يُطلق مهام MapReduce — بطيئة وهشّة عند هذا الحجم. استعلامان بسيطان مع ترتيب في Python أسرع وأوثق، وهناك اختبار يفرض ذلك.

**PyHive تُستورد داخل الدالة.**
تثبيت PyHive و Thrift على Windows مزعج. الاستيراد المؤجّل يبقي الوحدة قابلة للاستيراد — ومجموعة الاختبارات قابلة للتشغيل — على أجهزة لا تملكهما.

**WebHDFS بدل مكتبة عميل Hadoop.**
بلا JVM، وبلا تثبيت Hadoop، وبلا اعتماديات أصلية على جانب Python. فقط `requests` و HTTP. والثمن هو التعامل يدويًا مع إعادة التوجيه 307 ذات الخطوتين.

**`hive.execution.engine=mr` و `mapreduce.framework.name=local`.**
بلا Tez، وبلا Spark، وبلا YARN. خدمتان أقل للتشغيل والتصحيح، وعند 400 صف يكون فرق الأداء غير ذي معنى.

**الـ DAG يتجاوز القيم الافتراضية للمكتبة.**
`sleep_seconds` من 2 إلى 15، و`fail_on_missing` من False إلى True. الاستخدام التفاعلي يريد السرعة والتسامح؛ والتشغيل المجدول يريد احترام حدود المعدّل والفشل بوضوح.

**`TICKERS` مشتقّة من `SYMBOLS`.**
قائمة لا يمكن أن تنحرف عن الأخرى إذا كانت إحداهما محسوبة من الأخرى.

**كل شيء مثبّت الإصدار.**
كل حزم Python الست تستخدم `==`. و Hadoop `3.5.0`، و Hive `4.2.0`، و Airflow `2.10.5-python3.12`، و PostgreSQL `16`، ومشغّل JDBC مثبّت بالإصدار *و* بـ SHA-256. الحزمة التي ستبنيها بعد ستة أشهر هي الحزمة التي بنيتها اليوم.

---

<a id="current-state"></a>

## 14. الوضع الحالي — ما يعمل، وما هو معطّل، وما هو ناقص

حالة صادقة بتاريخ هذا المستند. الدليل الذي يخفي العيوب ليس دليلًا كاملًا.

### ✅ ما يعمل

المسار داخل الحاويات هو المسار العامل: Airflow ← Parquet محلي ← HDFS ← Hive ← استعلام. وهو المسار الذي يستخدمه الـ DAG والذي صُمّم المشروع حوله.

### ⚠️ بيئة `.venv` المحلية لا تطابق `requirements.txt`

البيئة الافتراضية في هذا المستودع هي **Python 3.13.11** مع **pandas 3.0.3**، وتفتقر تمامًا إلى **`pyarrow` و `PyHive` و `thrift`**. بينما `requirements.txt` يثبّت `pandas==2.1.4` و `pyarrow==16.1.0`، وكل المستندات تقول استخدم Python 3.11 أو 3.12.

النتائج:
- `python -m market_pipeline.warehouse` يفشل — لا يوجد محرك Parquet مثبّت.
- `python -m scripts.query_hive` و `python -m scripts.chart_prices` يفشلان عند `from pyhive import hive`.
- `python -m unittest` **ما زال ينجح**، لأن كتابات Parquet مموّهة و PyHive يُستورد بشكل مؤجّل ويُرقَّع. فمجموعة الاختبارات لا تستطيع كشف هذا.

الحل: أعد بناء البيئة بـ `py -3.12 -m venv .venv` وأعد التثبيت من `requirements.txt`. كما توجد حزم `psycopg`/`psycopg_binary` مثبّتة وليست في `requirements.txt` — بقايا من تصميم مستودع PostgreSQL الأصلي.

### ⚠️ الرفع إلى WebHDFS من المضيف معطّل كامنًا

`hdfs_client.py` يستخدم افتراضيًا `HDFS_WEBHDFS_URL=http://localhost:9870/webhdfs/v1`، والمستندات تقدّمه كافتراضي محلي عامل. وهو ليس كذلك بالنسبة للرفع. الطلب `PUT` الأول يصل إلى الـ NameNode بنجاح، لكن إعادة التوجيه `307` تشير إلى اسم مضيف **الـ DataNode** (`datanode:9864`)، وخدمة `datanode` لا تنشر أي منافذ ولا يمكن تحليل اسمها من Windows. القراءة تعمل؛ أما الطلب `PUT` الثاني في عملية الرفع فلا.

المسار داخل الحاويات فقط — `http://namenode:9870/...` على شبكة Docker — هو الذي يرفع فعليًا.

### ⚠️ الاستبدال ليس ذرّيًا

`upload_market_warehouse` تنفّذ حذف ← إنشاء مجلد ← رفع لكل مجموعة بيانات. وبين الحذف واكتمال الرفع، يشير `market.prices` إلى مجلد فارغ ويُرجع أي استعلام متزامن صفر صفوف. و`max_active_runs=1` يمنع تصادم تشغيلين للـ DAG، لكنه لا يمنع شخصًا يستعلم في المنتصف.

### ⚠️ `validate_market_tables` بوابة ضعيفة

تتحقق فقط من `count > 0` لكل رمز. وستمرّ بسعادة على بيانات قديمة بشهر، أو ناقصة نصف أيام التداول، أو مليئة بالأصفار. فحوص الحداثة ونطاق عدد الصفوف هي الخطوة التالية البديهية.

### ℹ️ فجوات بنيوية

- **مجلد `dags/` في الجذر فارغ وغير مستخدم.** Airflow يقرأ من `airflow/dags/`. وأي شيء يوضع في `dags/` الجذر يُتجاهل بصمت.
- **لا يوجد ملف LICENSE** — وهذا قانونيًا يعني أن كل الحقوق محفوظة.
- **لا يوجد CI** — لا يوجد مجلد `.github/` إطلاقًا.
- **لا مدقق أسلوب ولا منسّق ولا مدقق أنواع**؛ ولا `pyproject.toml` ولا `setup.py` ولا `Makefile`.
- **لا يوجد اختبار شامل** — كل اختبار يموّه حدوده.
- القيمة الافتراضية `TSLA` في `scripts/query_hive.py` هي المكان الوحيد الذي تتكرّر فيه قائمة الرموز خارج `symbols_config.py`. احذف TSLA من `SYMBOLS` وسينكسر ذلك الافتراضي.

### ℹ️ انحراف التوثيق

- قسم `[Unreleased]` في `CHANGELOG.md` لا يذكر `README101.ar.md` رغم أنه أُضيف في commit لاحق.
- `docs/project-structure.md` يسرد ثلاثة ملفات فقط تحت `docs/` — ويغفل `arabic-startup-guide.md`.
- كل من `docs/hadoop-hive-airflow-runbook.md` و `docs/arabic-startup-guide.md` يغفل خدمة `hadoop-storage-init` من جدول الخدمات.
- هذان المستندان يستخدمان أيضًا `docker compose exec` مجرّدًا دون رايتي `-f` اللتين تستخدمهما ملفات README باستمرار.

### ℹ️ نظافة الأسرار

`.env` هو المكان الوحيد الذي يُخزَّن فيه أي اعتماد، وهو مستثنى من git بثلاث قواعد في `.gitignore` (انظر القسم 10). والمفتاح لم يظهر إطلاقًا في تاريخ git لهذا المستودع.

كما أن مجلدات بيانات المحرّرات والوكلاء المحلية — `.agents/` و `.claude/` و `.codex/` و `.openai/` — كلها مستثناة عبر `.gitignore` الخاص بالمستودع نفسه، فلا يستطيع أي ملف إعدادات محلي لأداة أن يحمل اعتمادًا إلى commit، لا على هذا الجهاز ولا على نسخة جديدة.

وإذا انكشف مفتاح يومًا، دوّره عند المزوّد وحدّث `.env`. والتدوير هنا لا يكلّف شيئًا: المفتاح يُقرأ وقت التشغيل من البيئة، فلا حاجة لتعديل أي كود.

---

<a id="glossary"></a>

## 15. مسرد المصطلحات

| المصطلح | المعنى |
| --- | --- |
| **OHLCV** | Open، High، Low، Close، Volume — سجل السعر اليومي القياسي |
| **DataFrame** | جدول pandas في الذاكرة |
| **Parquet** | صيغة ملفات ثنائية عمودية؛ تخزّن الأنواع وتُضغط جيدًا |
| **HDFS** | نظام ملفات Hadoop الموزّع |
| **NameNode** | عقل HDFS — يحفظ شجرة المجلدات ومواقع الكتل |
| **DataNode** | تخزين HDFS — يحمل كتل الملفات الفعلية |
| **WebHDFS** | واجهة REST/HTTP لـ HDFS؛ تُستخدم هنا لتجنّب مكتبات عميل Hadoop |
| **معامل النسخ** | كم نسخة من كل كتلة يحفظها HDFS. `1` هنا |
| **Hive** | محرك استعلام SQL فوق ملفات في HDFS |
| **Metastore** | الخدمة (وقاعدة PostgreSQL) التي تحفظ تعريفات جداول Hive |
| **جدول خارجي** | جدول Hive فوق ملفات موجودة مسبقًا. حذفه لا يحذف البيانات أبدًا |
| **HiveServer2** | الخدمة التي تتصل بها على المنفذ `10000` لتنفيذ SQL |
| **Beeline** | عميل SQL السطري الخاص بـ Hive |
| **MapReduce / `mr`** | محرك المعالجة الأصلي في Hadoop؛ بطيء لكن بلا اعتماديات |
| **YARN** | مدير موارد العنقود في Hadoop. **غير مستخدم هنا** |
| **Airflow** | منسّق سير العمل |
| **DAG** | رسم بياني موجّه غير دوري — تعريف سير عمل |
| **مهمة (Task)** | خطوة واحدة في DAG |
| **XCom** | مخزن مفتاح-قيمة صغير في Airflow لتمرير البيانات بين المهام |
| **LocalExecutor** | منفّذ Airflow الذي يشغّل المهام كعمليات محلية |
| **Catchup** | تعويض Airflow لكل فترة فائتة منذ `start_date`. معطّل هنا |
| **Idempotent** | تشغيله مرتين يعطي نفس نتيجة تشغيله مرة |
| **إعادة توجيه `307`** | "Temporary Redirect" في HTTP — الخطوة الأولى في كل كتابة WebHDFS |
| **Bind mount** | مجلد من المضيف يُربط داخل حاوية؛ التعديلات فورية |
| **Named volume** | تخزين يديره Docker ينجو من `down` لكن لا ينجو من `down -v` |

---

<a id="where-to-go-next"></a>

## 16. إلى أين بعد ذلك

**مستندات أخرى في هذا المستودع:**

- [README.md](README.md) — المرجع الرئيسي: الإعداد، مخطط البنية، حل المشكلات.
- [README101.md](README101.md) — الدليل السردي الطويل، 21 قسمًا، بما فيها تاريخ المشروع.
- [README101.ar.md](README101.ar.md) — النسخة العربية من السابق.
- [CHANGELOG.md](CHANGELOG.md) — سجل الإصدارات.
- [docs/hadoop-hive-airflow.md](docs/hadoop-hive-airflow.md) — دليل المفاهيم.
- [docs/hadoop-hive-airflow-runbook.md](docs/hadoop-hive-airflow-runbook.md) — دليل التشغيل.
- [docs/project-structure.md](docs/project-structure.md) — خريطة المجلدات وأين تنتمي الملفات الجديدة.
- [docs/arabic-startup-guide.md](docs/arabic-startup-guide.md) — دليل التشغيل اليومي بالعربية.

**ترتيب القراءة المقترح إن كنت جديدًا:** هذا الملف ← الـ DAG ← مجلد `market_pipeline/` بترتيب تدفق البيانات (`symbols_config` ← `extract` ← `warehouse` ← `hdfs_client` ← `hive_client`) ← ملفا compose.

**الخطوات التالية الطبيعية للمشروع نفسه**، مرتّبة تقريبًا حسب القيمة:

1. أعد بناء `.venv` على Python 3.12 لتعمل السكربتات المحلية فعليًا.
2. دوّر مفتاح الواجهة وأضف `.claude/` إلى `.gitignore`.
3. اجعل الاستبدال في HDFS ذرّيًا — ارفع إلى مسار مؤقت ثم بدّل.
4. قوِّ `validate_market_tables` بفحص حداثة.
5. أضف ملف `LICENSE`.
6. أضف CI يشغّل `python -m unittest` و `docker compose config --quiet`.
7. قسّم `market.prices` حسب التاريخ ليتمكّن كل تشغيل من الإضافة بدل الاستبدال.
8. احذف مجلد `dags/` غير المستخدم في الجذر.

---

*هذا المشروع للتعلّم. لا شيء فيه يُعدّ نصيحة مالية أو استثمارية.*

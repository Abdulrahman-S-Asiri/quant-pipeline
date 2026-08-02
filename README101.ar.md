# دليل المشروع الكامل — Quant Pipeline 101

> This is the Arabic version. For the English guide see [README101.md](README101.md).

هذا الدليل يشرح المشروع بالكامل من بدايته إلى وضعه الحالي. يفترض أنك تعرف بعض Python وبعض SQL، لكنه لا يفترض أي معرفة سابقة بـ Hadoop أو Hive أو Airflow.

اقرأه كاملًا مرة واحدة، ثم استخدمه بعد ذلك كخريطة مرجعية.

## كيف تقرأ هذا الدليل

المشروع فيه ثلاثة مستويات من التوثيق. اختر المناسب لحاجتك:

| الملف | استخدمه عندما تريد |
| --- | --- |
| **`README101.ar.md`** (هذا الملف) | أن تفهم المشروع — ما هو، ولماذا كل أداة موجودة، وماذا يفعل كل ملف |
| [`README101.md`](README101.md) | نفس المحتوى بالإنجليزية |
| [`README.md`](README.md) | البحث السريع عن أمر أو منفذ أو إعداد أو مخطط جدول |
| [`docs/arabic-startup-guide.md`](docs/arabic-startup-guide.md) | خطوات التشغيل اليومي بالعربية |
| [`CHANGELOG.md`](CHANGELOG.md) | معرفة ما تغيّر في كل إصدار |

إذا كان لديك خمس دقائق فقط، اقرأ [ما هذا المشروع](#what-this-project-is) و[الصورة الكاملة](#the-whole-flow).

---

## المحتويات

1. [ما هذا المشروع](#what-this-project-is)
2. [الصورة الكاملة في مخطط واحد](#the-whole-flow)
3. [الأدوات، أداة أداة](#the-stack)
4. [كيف وصل المشروع إلى هنا](#how-we-got-here)
5. [قبل أن تبدأ](#before-you-start)
6. [التثبيت والإعداد](#installation)
7. [أول تشغيل](#first-run)
8. [ماذا حدث بالضبط](#what-happened)
9. [تأكد أن العملية نجحت](#verify)
10. [فهم الكود، ملفًا ملفًا](#understanding-the-code)
11. [جدولا Hive](#the-two-tables)
12. [مرجع الإعدادات](#configuration)
13. [تشغيل الأجزاء بدون Airflow](#without-airflow)
14. [أوامر البناء والاختبار والفحص](#commands)
15. [هيكل المشروع](#layout)
16. [مهام شائعة](#common-tasks)
17. [حل المشكلات](#troubleshooting)
18. [الحدود والأمان](#limits)
19. [المساهمة في المشروع](#contributing)
20. [مسرد المصطلحات](#glossary)
21. [الترخيص](#license)

---

<a id="what-this-project-is"></a>

## ما هذا المشروع

Quant Pipeline هو **مشروع هندسة بيانات محلي مبني للتعلّم**. يشغّل مستودع بيانات صغيرًا لكنه متكامل على جهاز واحد.

كل يوم ينفّذ الخطوات الثماني نفسها:

1. يجلب أسعار الأسهم اليومية من واجهة Alpha Vantage.
2. يفحص وينظّف قيم open و high و low و close و volume.
3. يبني جدولين نظيفين: `symbols` و `prices`.
4. يحفظهما كملفات Parquet على القرص.
5. يرفع هذه الملفات إلى Hadoop HDFS.
6. ينشئ جدولي Hive يشيران إلى ملفات HDFS.
7. يتحقق أن كل سهم لديه صف سعر واحد على الأقل.
8. يتيح لك الاستعلام بـ SQL أو رسم مخطط بياني.

Airflow يشغّل الخطوات من 1 إلى 7 بالترتيب الصحيح، ويعيد المحاولة عند الفشل، ويعرض لك ما حدث.

يتابع المشروع أربعة أسهم افتراضيًا: `IBM` و `GOOGL` و `TSLA` و `NVDA`.

### ما لا يشمله المشروع عمدًا

هذه القائمة لا تقل أهمية عن قائمة المزايا. المشروع يبقى صغيرًا عن قصد:

- لا يوجد Spark.
- لا يوجد YARN cluster.
- لا توجد خدمات سحابية.
- لا يوجد streaming أو بيانات لحظية.
- لا يوجد تطبيق ويب خاص — تستخدم شاشات Airflow و Hadoop الجاهزة.
- لا يوجد إعداد أمني للإنتاج.

> هذا المشروع للتعلّم المحلي. غير جاهز للإنتاج ولا للإنترنت العام.

---

<a id="the-whole-flow"></a>

## الصورة الكاملة في مخطط واحد

```mermaid
flowchart TD
    API["Alpha Vantage API<br/>TIME_SERIES_DAILY"] --> PY["Python + pandas<br/>جلب وفحص وتنظيف"]
    PY --> PQ["ملفات Parquet محلية<br/>خطوة مؤقتة قصيرة"]
    PQ --> HDFS["Hadoop HDFS<br/>/warehouse/market"]
    HDFS --> HIVE["جداول Hive الخارجية<br/>market.symbols, market.prices"]
    HIVE --> USE["Beeline SQL<br/>query_hive.py<br/>chart_prices.py"]

    AF["Airflow DAG<br/>market_daily_prices"] -. مهمة 1 .-> PY
    AF -. مهمة 2 .-> HDFS
    AF -. مهمة 3 .-> HIVE
    AF -. مهمة 4 .-> HIVE

    APG[("Airflow PostgreSQL<br/>حالة Airflow فقط")] -. تدعم .-> AF
    HPG[("Hive PostgreSQL<br/>تعريفات الجداول فقط")] -. تدعم .-> HIVE
```

أهم نقطة يجب فهمها من هذا المخطط:

> **PostgreSQL لا يخزّن أسعار الأسهم إطلاقًا.** توجد قاعدتا PostgreSQL في المشروع. واحدة تحفظ حالة Airflow الداخلية، والأخرى تحفظ تعريفات جداول Hive. أما بيانات السوق نفسها فتعيش كملفات Parquet داخل HDFS.

كثير من المبتدئين يفترض أن قاعدة البيانات هي التي تحمل البيانات. هنا HDFS يحمل البيانات، و Hive يحمل *وصف* هذه البيانات فقط.

---

<a id="the-stack"></a>

## الأدوات، أداة أداة

| الأداة | الإصدار المثبّت | وظيفتها هنا |
| --- | --- | --- |
| Python + pandas | pandas `2.1.4` | جلب وفحص وإعادة تشكيل استجابة الواجهة |
| PyArrow | `16.1.0` | كتابة جداول pandas بصيغة Parquet |
| Parquet | — | صيغة الملفات على القرص للبيانات النظيفة |
| Hadoop HDFS | `3.5.0` | تخزين ملفات Parquet |
| Hive | `4.2.0` | وضع جداول SQL فوق تلك الملفات |
| Airflow | `2.10.5-python3.12` | تشغيل وجدولة وإعادة محاولة وعرض الخطوات الأربع |
| PostgreSQL | `16` (نسختان) | بيانات تعريفية فقط — حالة Airflow و Hive metastore |
| PostgreSQL JDBC | `42.7.8` | يتيح لـ Hive metastore التحدث مع PostgreSQL |
| Docker Compose | — | تشغيل كل ما سبق على جهاز واحد |
| Matplotlib | `3.10.9` | رسم مخطط أسعار الإغلاق محليًا |

### لماذا كل أداة

**pandas** — الواجهة ترجع JSON متداخلًا بأسماء مفاتيح غريبة مثل `"1. open"`. مكتبة pandas تحوّل ذلك إلى جدول في أسطر قليلة وتتولى تحويل الأنواع.

**Parquet** — صيغة ملفات عمودية مصممة للتحليلات. أفضل من CSV هنا لسببين: Hive يقرأها بكفاءة، وهي تخزّن المخطط (schema) داخل الملف فلا يُخمَّن نوع أي عمود خطأً.

**HDFS** — طبقة التخزين. نظام ملفات موزّع، فهو يعلّمك النمط الحقيقي المستخدم في الشركات، رغم أن المشروع يشغّل NameNode واحدًا و DataNode واحدًا مع نسخة واحدة من كل block.

**Hive** — طبقة SQL. لا ينقل البيانات ولا ينسخها. يخزّن *تعريف جدول* يقول: "توجد ملفات Parquet في هذا المسار داخل HDFS، وهذه أعمدتها". بعدها تستطيع تشغيل SQL عادي عليها.

**Airflow** — المنظّم (orchestrator). لا يلمس بيانات السوق نفسها. يشغّل المهام بالترتيب، ويعيد محاولة المهمة الفاشلة مرتين، ويعطيك شاشة بمربعات خضراء وحمراء.

**PostgreSQL** — يحتاجه Airflow و Hive metastore لتخزين حالتهما الداخلية. لا أكثر.

**Docker Compose** — تثبيت Hadoop و Hive و Airflow يدويًا صعب. Compose يشغّلها كلها، ويربط الشبكة بينها، ويتيح حذف كل شيء بأمر واحد.

---

<a id="how-we-got-here"></a>

## كيف وصل المشروع إلى هنا

المشروع لم يبدأ بـ Hadoop.

التصميم الأول كان بسيطًا:

```text
Alpha Vantage API -> Python -> PostgreSQL
```

هذا يعمل، لكنه لا يعلّم شيئًا عن الأدوات المستخدمة في منصات البيانات الحقيقية. لذلك استُبدلت طبقة التخزين:

```text
Alpha Vantage API -> Python -> ملفات Parquet -> Hadoop HDFS -> Hive SQL
```

بقي PostgreSQL في المشروع، لكن دوره تغيّر كليًا — من *مستودع البيانات* إلى *مخزن بيانات تعريفية لخدمتين*.

ملاحظتان صادقتان عن هذا التاريخ:

- هذا الانتقال موثّق في [`docs/hadoop-hive-airflow.md`](docs/hadoop-hive-airflow.md)، لكنه **حدث قبل أول commit**. أول commit في هذا المستودع يستخدم HDFS و Hive أصلًا، فلن تجد نسخة PostgreSQL في تاريخ Git.
- كل ما هو *موجود فعلًا* في تاريخ Git مسجّل في [`CHANGELOG.md`](CHANGELOG.md).

---

<a id="before-you-start"></a>

## قبل أن تبدأ

| المتطلب | لماذا تحتاجه |
| --- | --- |
| Docker Desktop بمحرك Linux containers | لتشغيل Hadoop و Hive و Airflow و PostgreSQL |
| اتصال بالإنترنت | لتنزيل صور Docker وبيانات الأسعار اليومية |
| مفتاح Alpha Vantage مجاني | مطلوب لجلب بيانات السوق |
| Python 3.11 أو 3.12 | مطلوب فقط للسكربتات المحلية والاختبارات |

Python 3.12 هو الخيار الأنسب لأن صورة Airflow تستخدمه.

> **لا تستخدم Python 3.13.** إصدار PyArrow المثبّت `16.1.0` ليس له نسخة متوافقة معه، وسيفشل التثبيت.

يجب أن تكون هذه المنافذ المحلية فارغة قبل البدء:

| المنفذ | الخدمة |
| --- | --- |
| `8080` | واجهة Airflow |
| `9870` | واجهة HDFS NameNode و WebHDFS |
| `8020` | خدمة ملفات HDFS |
| `9083` | Hive Metastore |
| `10000` | خدمة SQL لـ Hive (HiveServer2) |
| `10002` | شاشة حالة HiveServer2 |

---

<a id="installation"></a>

## التثبيت والإعداد

نفّذ كل الأوامر من جذر المشروع.

### 1. احصل على مفتاح الواجهة

أنشئ مفتاحًا مجانيًا من [alphavantage.co](https://www.alphavantage.co/support/#api-key). الباقة المجانية كافية لهذا المشروع.

### 2. أنشئ ملف الإعدادات المحلي

```powershell
Copy-Item .env.example .env
```

افتح `.env` واستبدل القيمة المؤقتة:

```text
ALPHAVANTAGE_API_KEY=ضع_مفتاحك_الحقيقي_هنا
AIRFLOW_UID=50000
HDFS_USER=airflow
```

> ملف `.env` مستثنى من Git. لا تضع المفتاح الحقيقي في الكود أو التوثيق أو السجلات أو أي commit. إذا انكشف المفتاح، غيّره فورًا من موقع alphavantage.co.

### 3. شغّل المشروع

أول مرة، أو بعد أي تعديل على Dockerfile أو `requirements.txt`:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d --build
```

كل تشغيل بعد ذلك يمكنه تخطي إعادة البناء:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d
```

على Windows يوجد مساعد يعيد البناء دائمًا:

```powershell
.\scripts\start-stack.bat
```

أول بناء يستغرق عدة دقائق. ينزّل صور Hadoop و Hive و PostgreSQL و Airflow، بالإضافة إلى مشغّل PostgreSQL JDBC الخاص بـ Hive.

### 4. تحقق أن الخدمات عملت

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml ps -a
```

معظم الخدمات يجب أن تظهر بحالة `Up`.

> ظهور `hadoop-storage-init` و `airflow-init` بحالة `Exited (0)` أمر **طبيعي ومتوقع**. هاتان مهمتان تهيئة تعملان مرة واحدة ثم تنتهيان. الأولى تصحّح ملكية مجلدات بيانات Hadoop، والثانية تجهّز قاعدة بيانات Airflow وحساب المدير.

---

<a id="first-run"></a>

## أول تشغيل

افتح [http://localhost:8080](http://localhost:8080) وسجّل الدخول بالحساب المحلي:

```text
Username: airflow
Password: airflow
```

بعدها:

1. ابحث عن الـ DAG باسم `market_daily_prices`.
2. يبدأ متوقفًا (paused). فعّله من المفتاح على اليسار.
3. اضغط **Trigger DAG**.
4. افتح عرض **Grid** أو **Graph**.
5. انتظر حتى تتحول المربعات الأربعة إلى الأخضر.

كلمة **DAG** هي مصطلح Airflow لسير العمل (workflow). و **Trigger DAG** يعني بدء تشغيلة واحدة منه.

المهام الأربع تعمل بترتيب صارم:

```text
fetch_transform_write_parquet
  -> upload_parquet_to_hdfs
    -> create_hive_market_tables
      -> validate_hive_prices
```

المهمة الأولى هي البطيئة. تنتظر 15 ثانية بين كل سهم وآخر حتى تبقى داخل حد الاستخدام المسموح من Alpha Vantage، فتوقّع دقيقة تقريبًا لأربعة أسهم.

الـ DAG مجدول `@daily`. لا يعوّض التواريخ الفائتة، ولا يسمح بأكثر من تشغيلة نشطة واحدة. المهمة الفاشلة تعيد المحاولة مرتين بفاصل دقيقتين.

---

<a id="what-happened"></a>

## ماذا حدث بالضبط

نفس التشغيلة مرة أخرى، لكن هذه المرة مع تسمية الدالة التي تنفّذ كل جزء.

**المهمة 1 — `fetch_transform_write_parquet`**

- تقرأ مفتاح الواجهة. إذا وُجد Airflow Variable باسم `ALPHAVANTAGE_API_KEY` فهو الذي يُستخدم، وإلا فقيمة `.env`.
- الدالة `fetch_prices_for_tickers()` تدور على الرموز الأربعة وتستدعي نقطة `TIME_SERIES_DAILY` مرة لكل رمز، مع انتظار 15 ثانية بين الاستدعاءات.
- الدالة `normalize_daily_prices()` تعيد تسمية `"1. open"` إلى `open` وهكذا، وتتحقق من عدم نقص أي حقل من OHLCV، وتحوّل الأسعار إلى `float` والكمية إلى `int64`، وترتّب حسب التاريخ، وتضيف عمودي `symbol` و `price_date`.
- الدالة `get_symbols_dataframe()` تبني جدول الرموز الصغير من `SYMBOLS`.
- الدالة `write_local_warehouse()` تحذف مجلد المخرجات إن وُجد، وتعيد إنشاءه، وتكتب ملفي Parquet.

**المهمة 2 — `upload_parquet_to_hdfs`**

- الدالة `upload_market_warehouse()` تتصل بـ HDFS عبر **واجهة WebHDFS REST**، لا عبر أداة `hdfs` في سطر الأوامر.
- تنشئ `/warehouse/market`، ثم لكل من `symbols` و `prices`: تحذف المجلد بشكل تعاودي، وتعيد إنشاءه، وتطلب من HDFS إنشاء الملف (فيرد بإعادة توجيه `307` نحو أحد الـ DataNodes)، ثم ترفع البيانات إلى ذلك العنوان.

**المهمة 3 — `create_hive_market_tables`**

- الدالة `create_market_tables()` تتصل بـ HiveServer2 عبر PyHive على بروتوكول Thrift.
- تنفّذ `CREATE DATABASE IF NOT EXISTS market`، ثم تحذف وتعيد إنشاء الجدولين كجداول `EXTERNAL` تشير إلى مجلدات HDFS.
- كلمة `EXTERNAL` مهمة: حذف الجدول يزيل التعريف فقط، ولا يمس الملفات أبدًا.

**المهمة 4 — `validate_hive_prices`**

- الدالة `validate_market_tables()` تنفّذ `SELECT symbol, COUNT(*) FROM market.prices GROUP BY symbol`.
- إذا كان أي رمز متوقّع بلا صفوف، ترفع الخطأ `Missing Hive prices for: ...` وتتحول المهمة إلى الأحمر.

---

<a id="verify"></a>

## تأكد أن العملية نجحت

اعرض الملفات التي وصلت إلى HDFS:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec namenode hdfs dfs -ls -R /warehouse/market
```

يجب أن ترى مجلد `symbols` ومجلد `prices`، وفي كل منهما ملف Parquet واحد.

اعرض جداول Hive:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec hiveserver2 beeline -u "jdbc:hive2://localhost:10000" -e "SHOW TABLES IN market;"
```

اقرأ صفوفًا فعلية:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec hiveserver2 beeline -u "jdbc:hive2://localhost:10000" -e "SELECT symbol, price_date, close FROM market.prices LIMIT 10;"
```

يمكنك أيضًا تصفح الملفات من المتصفح على [http://localhost:9870](http://localhost:9870) عبر **Utilities → Browse the file system**.

---

<a id="understanding-the-code"></a>

## فهم الكود، ملفًا ملفًا

هذا القسم يتبع مسار البيانات لا الترتيب الأبجدي. اقرأ الملفات بهذا الترتيب وسيتضح المشروع كاملًا.

### 1. [`market_pipeline/symbols_config.py`](market_pipeline/symbols_config.py)

**المصدر الوحيد للحقيقة** بخصوص الأسهم التي يتابعها المشروع.

```python
SYMBOLS = [
    {"symbol": "IBM", "company_name": "International Business Machines", "sector": "Technology"},
    ...
]
TICKERS = [s["symbol"] for s in SYMBOLS]
```

القائمة `TICKERS` *مشتقة* من `SYMBOLS`، فلا توجد قائمة ثانية في أي مكان يمكن أن تتعارض معها. هذا هو الملف الوحيد الذي تعدّله لتغيير قائمة الأسهم.

### 2. [`market_pipeline/symbols_dataset.py`](market_pipeline/symbols_dataset.py)

يحوّل قائمة الإعدادات إلى DataFrame.

- الدالة `get_symbols_dataframe()` تبني الجدول، ثم **تفشل بصوت عالٍ** إذا طُلب رمز بلا بيانات تعريفية — تحصل على `Missing symbol metadata for requested tickers: ...` بدلًا من جدول فارغ بصمت.
- المخرجات مرتبة حسب `symbol` لتبقى النتيجة ثابتة بين التشغيلات.

### 3. [`market_pipeline/extract.py`](market_pipeline/extract.py)

كل ما يتعامل مع واجهة Alpha Vantage.

| الدالة | ماذا تفعل |
| --- | --- |
| `get_api_key()` | ترجع المفتاح الممرَّر، وإلا `ALPHAVANTAGE_API_KEY`، وإلا ترفع خطأ |
| `normalize_daily_prices()` | تحوّل استجابة واحدة إلى DataFrame نظيف |
| `fetch_daily_prices()` | طلب HTTP واحد لرمز واحد، بمهلة 10 ثوانٍ |
| `fetch_prices_for_tickers()` | تدور على الرموز مع انتظار بينها |
| `run_extract()` | غلاف مبسّط يطبع عدد الصفوف |

عملية التنظيف داخل `normalize_daily_prices()` تستحق قراءة متأنية:

```python
df = df.rename(columns={"1. open": "open", "2. high": "high", ...})

missing = {"open", "high", "low", "close", "volume"} - set(df.columns)
if missing:
    raise RuntimeError(f"[{symbol}] missing price fields: {sorted(missing)}")

df = df.astype({"open": float, ..., "volume": "int64"})
df.index = pd.to_datetime(df.index)
df = df.sort_index()
df["price_date"] = df.index.strftime("%Y-%m-%d")
```

سطرًا بسطر: أعد تسمية مفاتيح الواجهة الغريبة، ارفض المتابعة إذا نقص أي حقل سعر، افرض الأنواع الصحيحة بدل تركها نصوصًا، رتّب من الأقدم إلى الأحدث، واحفظ التاريخ كنص بصيغة `YYYY-MM-DD`.

**سلوكان يختلفان حسب المستدعي:**

- القيمة `fail_on_missing` افتراضها `False` في هذا الملف، أي أن الرمز بلا بيانات يطبع رسالة ويرجع جدولًا فارغًا. لكن الـ DAG يمرر `True`، فيفشل في المسار المجدول.
- القيمة `sleep_seconds` افتراضها `2` هنا، بينما يمرر الـ DAG القيمة `15`.

### 4. [`market_pipeline/warehouse.py`](market_pipeline/warehouse.py)

يدمج مجموعتَي البيانات ويكتب ملفات Parquet.

- الدالة `build_market_datasets()` تبني جدول الرموز، تجلب الأسعار، ثم ترتّب الأسعار حسب `["symbol", "price_date"]`.
- الدالة `write_local_warehouse()` تكتب إلى `data/warehouse/latest/` افتراضيًا.

التفصيل المهم هو أول ما تفعله:

```python
if output_dir.exists():
    shutil.rmtree(output_dir)
```

**كل تشغيلة تمسح مجلد المخرجات وتبدأ من الصفر.** هذه ليست إضافة (append). راجع [جدولا Hive](#the-two-tables).

شكل المخرجات:

```text
<warehouse dir>/
  symbols/symbols.parquet
  prices/prices.parquet
```

### 5. [`market_pipeline/hdfs_client.py`](market_pipeline/hdfs_client.py)

يرفع تلك الملفات إلى HDFS عبر **واجهة WebHDFS REST** على HTTP عادي. لا حاجة لمكتبة Hadoop ولا لأداة `hdfs` على جهازك — فقط مكتبة `requests`.

الصنف `WebHdfsClient` يوفّر ثلاث عمليات:

| الدالة | HTTP | ملاحظة |
| --- | --- | --- |
| `mkdirs()` | `PUT ?op=MKDIRS` | تنشئ مجلدًا |
| `delete()` | `DELETE ?op=DELETE` | تعاودي؛ ورمز `404` يُعامل كنجاح |
| `upload_file()` | `PUT ?op=CREATE` ثم `PUT` | خطوتان — انظر أدناه |

الرفع على خطوتين هو آلية عمل WebHDFS نفسها. أول `PUT` يذهب إلى الـ NameNode، فيرد بـ `307 Temporary Redirect` مع ترويسة `Location` تشير إلى أحد الـ DataNodes. ثم تُرسل البيانات إلى ذلك العنوان الثاني. الكود يتحقق من الرمز `307` تحديدًا ويفشل برسالة واضحة إن جاء غيره.

الدالة `upload_market_warehouse()` هي التي يستدعيها الـ DAG. لكل مجموعة بيانات تنفّذ: حذف ← إنشاء مجلد ← رفع، فيبقى مجلد HDFS مطابقًا للمجلد المحلي دائمًا.

### 6. [`market_pipeline/hive_client.py`](market_pipeline/hive_client.py)

ينشئ الجداول ويتحقق من النتيجة.

- الدالة `get_hive_connection()` تتصل عبر PyHive على Thrift بـ `HIVE_HOST:HIVE_PORT` باستخدام `NOSASL` — بلا مصادقة، وهذا مقبول فقط لأن التشغيل محلي.
- الدالة `create_market_tables()` تنفّذ خمس جمل: إنشاء قاعدة البيانات، ثم حذف وإعادة إنشاء كل جدول كـ `EXTERNAL ... STORED AS PARQUET LOCATION '...'`.
- الدالة `validate_market_tables()` تعدّ الصفوف لكل رمز وترفع خطأ إذا كان أي رمز متوقّع بلا صفوف.

لاحظ أن `pyhive` مستورد *داخل* الدالة `get_hive_connection()` لا في أعلى الملف. هذا يبقي الوحدة قابلة للاستيراد — والاختبارات قابلة للتشغيل — على جهاز غير مثبّت عليه PyHive.

### 7. [`airflow/dags/market_prices_dag.py`](airflow/dags/market_prices_dag.py)

تعريف سير العمل، مكتوب بواجهة Airflow TaskFlow (المزخرفان `@dag` و `@task`).

ثلاثة أمور في هذا الملف يسهل تفويتها:

**يضيف المشروع إلى مسار الاستيراد بنفسه.**

```python
PROJECT_ROOT = Path("/opt/airflow/project")
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
```

المستودع كله مربوط (bind-mounted) داخل الحاوية على المسار `/opt/airflow/project`. هذا ما يجعل `import market_pipeline` يعمل.

**متغيرات Airflow تتفوق على ملف `.env`.**

```python
api_key = Variable.get("ALPHAVANTAGE_API_KEY", default_var=os.getenv("ALPHAVANTAGE_API_KEY"))
```

إذا أنشأت Airflow Variable بهذا الاسم من الواجهة، فستُستخدم قيمته ويُتجاهل `.env`.

**يتجاوز قيمتين افتراضيتين** — `sleep_seconds=15` (بدل 2) و `fail_on_missing=True` (بدل `False`). فالمسار المجدول أبطأ وأكثر صرامة من نفس الكود عند تشغيله يدويًا.

إعدادات الـ DAG: `schedule="@daily"` و `catchup=False` و `max_active_runs=1` و `retries=2` و `retry_delay=2 minutes` و `start_date=2026-01-01`.

### 8. [`scripts/query_hive.py`](scripts/query_hive.py)

يطبع أحدث 10 صفوف لسهم `TSLA`.

يبدو أعقد من استخدام `JOIN` واحد، وهذا مقصود. ينفّذ استعلامين بسيطين ويقوم بالترتيب داخل Python بدل أن يطلب من Hive تنفيذ `JOIN` و `ORDER BY`. على هذا الإعداد المحلي أحادي العقدة بمحرك `mr`، هذا الأسلوب أسرع وأكثر موثوقية.

### 9. [`scripts/chart_prices.py`](scripts/chart_prices.py)

يقرأ كل صفوف `market.prices`، ويرسم مخطط خط لسعر الإغلاق لكل رمز داخل شبكة، ثم يحفظه:

```text
artifacts/charts/all_symbols_close.png
```

ينشئ المجلد إن لم يكن موجودًا، ثم يستدعي `plt.show()` التي تفتح نافذة عند تشغيله على سطح المكتب.

---

<a id="the-two-tables"></a>

## جدولا Hive

| الجدول | الأعمدة | مسار HDFS |
| --- | --- | --- |
| `market.symbols` | `symbol STRING`, `company_name STRING`, `sector STRING` | `/warehouse/market/symbols` |
| `market.prices` | `symbol STRING`, `price_date STRING`, `open DOUBLE`, `high DOUBLE`, `low DOUBLE`, `close DOUBLE`, `volume BIGINT` | `/warehouse/market/prices` |

### لماذا `price_date` من نوع STRING

يُخزَّن كنص بصيغة `YYYY-MM-DD` لا كنوع `DATE` في Hive. لأن هذه الصيغة ترتّب ترتيبًا صحيحًا كنص، تبقى `ORDER BY price_date` تعطي النتيجة الصحيحة، وتنجو القيمة من رحلة Parquet و Hive بلا مفاجآت في المناطق الزمنية. المقابل أن الحسابات على التواريخ في SQL تحتاج تحويل نوع أولًا.

### كل تشغيلة استبدال كامل

هذا أهم سلوك يجب فهمه، ومن السهل أن يُفهم خطأً:

| الطبقة | ماذا يحدث في كل تشغيلة |
| --- | --- |
| مجلد Parquet المحلي | يُحذف بـ `shutil.rmtree` ثم يُعاد بناؤه |
| مجلدا `symbols/` و `prices/` في HDFS | يُحذفان تعاوديًا ثم يُعاد إنشاؤهما |
| جداول Hive | `DROP TABLE` ثم `CREATE EXTERNAL TABLE` |

لا شيء يُضاف ولا يُحفظ أي تاريخ. تشغيلة اليوم تستبدل بيانات الأمس بالكامل.

نتيجتان تستحقان الانتباه:

- **الاستبدال ليس ذريًا (atomic).** توجد فترة قصيرة تكون فيها مجلدات HDFS فارغة. أي استعلام يعمل في تلك اللحظة بالضبط لن يرى صفوفًا.
- **تغيير قائمة الأسهم يعيد كتابة كل شيء.** أول تشغيلة ناجحة بعد تعديل `SYMBOLS` تترك بيانات القائمة الجديدة فقط.

---

<a id="configuration"></a>

## مرجع الإعدادات

ملف `.env` يحمل الإعدادات الثلاثة التي يحتاجها معظم الناس:

| الاسم | الافتراضي | الاستخدام |
| --- | --- | --- |
| `ALPHAVANTAGE_API_KEY` | لا يوجد — مطلوب | مفتاح الواجهة الخاص بك |
| `AIRFLOW_UID` | `50000` | معرّف المستخدم لحاويات Airflow |
| `HDFS_USER` | `airflow` | اسم المستخدم المرسل مع طلبات WebHDFS |

الكود يقرأ هذه أيضًا. جميعها لها قيم افتراضية تعمل، فنادرًا ما تحتاج ضبطها يدويًا:

| الاسم | الافتراضي محليًا | يُقرأ في |
| --- | --- | --- |
| `MARKET_LOCAL_WAREHOUSE_DIR` | `data/warehouse/latest` | [warehouse.py:15](market_pipeline/warehouse.py#L15) |
| `HDFS_WEBHDFS_URL` | `http://localhost:9870/webhdfs/v1` | [hdfs_client.py:15](market_pipeline/hdfs_client.py#L15) |
| `HDFS_USER` | `airflow` | [hdfs_client.py:16](market_pipeline/hdfs_client.py#L16) |
| `HIVE_HOST` | `localhost` | [hive_client.py:17](market_pipeline/hive_client.py#L17) |
| `HIVE_PORT` | `10000` | [hive_client.py:18](market_pipeline/hive_client.py#L18) |
| `HIVE_USERNAME` | `airflow` | [hive_client.py:19](market_pipeline/hive_client.py#L19) |
| `HIVE_AUTH` | `NOSASL` | [hive_client.py:20](market_pipeline/hive_client.py#L20) |
| `HIVE_MARKET_HDFS_URI` | `hdfs://namenode:8020/warehouse/market` | [hive_client.py:35](market_pipeline/hive_client.py#L35) |

### نفس الإعدادات داخل Docker

الحاويات لا تستطيع الوصول إلى `localhost`، لذلك يستبدلها [`docker-compose.airflow.yml`](docker-compose.airflow.yml) بأسماء الخدمات:

| الاسم | القيمة داخل الحاويات |
| --- | --- |
| `HDFS_WEBHDFS_URL` | `http://namenode:9870/webhdfs/v1` |
| `HIVE_HOST` | `hiveserver2` |
| `MARKET_LOCAL_WAREHOUSE_DIR` | `/tmp/market_warehouse/latest` |
| `PYTHONPATH` | `/opt/airflow/project` |

لهذا السبب تستخدم القيم الافتراضية المحلية `localhost` بينما قيم الحاويات لا تستخدمه — نفس الكود يعمل في المكانين.

---

<a id="without-airflow"></a>

## تشغيل الأجزاء بدون Airflow

مفيد عندما تريد اختبار خطوة واحدة، أو عندما لا يكون Docker يعمل.

اضبط المفتاح لنافذة PowerShell الحالية أولًا:

```powershell
$env:ALPHAVANTAGE_API_KEY = "ضع_مفتاحك_الحقيقي_هنا"
```

| الأمر | ماذا يفعل | يحتاج Docker؟ |
| --- | --- | --- |
| `.\.venv\Scripts\python.exe -m market_pipeline.symbols_dataset` | يطبع جدول الرموز | لا |
| `.\.venv\Scripts\python.exe -m market_pipeline.extract` | يجلب الأسعار ويطبع آخر 10 صفوف | لا |
| `.\.venv\Scripts\python.exe -m market_pipeline.warehouse` | يبني ملفي Parquet محليًا | لا |
| `.\.venv\Scripts\python.exe -m scripts.query_hive` | يطبع أحدث 10 صفوف لـ TSLA | نعم |
| `.\.venv\Scripts\python.exe -m scripts.chart_prices` | يحفظ المخطط ويعرضه | نعم |

أمران يجب معرفتهما:

- **لا يقبل أي منها وسائط سطر أوامر.** لتغيير سلوكها، عدّل القيم الافتراضية داخل الملف.
- الأمر `market_pipeline.warehouse` يكتب إلى `data/warehouse/latest/` ويتوقف عندها. **لا يرفع** شيئًا إلى HDFS.

---

<a id="commands"></a>

## أوامر البناء والاختبار والفحص

Python اختياري لمسار Docker. ثبّته عندما تريد تشغيل الاختبارات أو السكربتات المساعدة.

### تجهيز البيئة

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

الاعتماديات المثبّتة، من [`requirements.txt`](requirements.txt):

```text
matplotlib==3.10.9
pandas==2.1.4
pyarrow==16.1.0
PyHive==0.7.0
requests==2.34.2
thrift==0.20.0
```

### تشغيل الاختبارات

```powershell
.\.venv\Scripts\python.exe -m unittest
```

الاختبارات في [`tests/test_market_transform.py`](tests/test_market_transform.py) وتستخدم وحدة `unittest` من المكتبة القياسية — **وليس pytest**. تغطي تطبيع الأعمدة وترتيبها، وأولوية مفتاح الواجهة، وترميز روابط WebHDFS وترتيب الاستدعاءات، وسلوك إعادة البناء من الصفر، وخطأ التحقق من الرمز الناقص، ورسم المخطط بلا واجهة رسومية، والترتيب داخل Python في مساعد الاستعلام.

كل اختبار يستخدم mocks ومجلدات مؤقتة. لا شيء يستدعي الواجهة الحقيقية ولا يحتاج Hive يعمل، فالمجموعة سريعة وآمنة للتشغيل في أي وقت.

### التحقق من ملفات Compose

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml config --quiet
```

عدم ظهور أي مخرجات يعني أن الملفين سليمان ودمجهما صحيح.

### ما هو غير موجود

اعرفها حتى لا تبحث عنها:

- لا يوجد linter ولا formatter ولا مدقق أنواع — لا ruff ولا black ولا flake8 ولا mypy.
- لا يوجد `pyproject.toml` ولا `setup.py` ولا `Makefile`.
- **لا يوجد CI.** لا توجد GitHub Actions. شغّل الأمرين أعلاه محليًا قبل فتح أي pull request.

---

<a id="layout"></a>

## هيكل المشروع

```text
.
|-- airflow/
|   |-- dags/
|   |   `-- market_prices_dag.py    سير العمل اليومي ومهامه الأربع
|   `-- Dockerfile                  Airflow 2.10.5 + حزم المشروع
|-- docs/
|   |-- hadoop-hive-airflow.md      دليل مفاهيم الأدوات الثلاث
|   |-- hadoop-hive-airflow-runbook.md  التشغيل والتحقق والإيقاف والإصلاح
|   |-- project-structure.md        أين يوضع كل نوع من الملفات
|   `-- arabic-startup-guide.md     خطوات التشغيل اليومي بالعربية
|-- hadoop/config/                  core-site, hdfs-site, hive-site, mapred-site
|-- hive/
|   `-- Dockerfile                  Hive 4.2.0 + مشغّل PostgreSQL JDBC
|-- market_pipeline/                كود المسار
|   |-- symbols_config.py           قائمة الأسهم (المصدر الوحيد)
|   |-- symbols_dataset.py          الإعدادات -> DataFrame
|   |-- extract.py                  الجلب والفحص والتنظيف
|   |-- warehouse.py                بناء وكتابة ملفات Parquet
|   |-- hdfs_client.py              الرفع عبر WebHDFS
|   `-- hive_client.py              إنشاء جداول Hive والتحقق منها
|-- scripts/
|   |-- query_hive.py               طباعة أحدث أسعار TSLA
|   |-- chart_prices.py             حفظ مخطط أسعار الإغلاق
|   `-- start-stack.bat             مشغّل المشروع على Windows
|-- tests/
|   `-- test_market_transform.py    اختبارات الوحدة
|-- .env.example                    قالب إعدادات آمن
|-- docker-compose.yml              خدمات Hadoop و Hive
|-- docker-compose.airflow.yml      خدمات Airflow
|-- requirements.txt                الحزم المثبّتة
|-- CHANGELOG.md                    ما تغيّر ومتى
|-- README.md                       الدليل المرجعي
|-- README101.md                    الدليل الكامل بالإنجليزية
`-- README101.ar.md                 هذا الدليل
```

أين توضع الملفات الجديدة:

```text
منطق المسار          -> market_pipeline/
أمر يدوي              -> scripts/
سير عمل Airflow       -> airflow/dags/
إعدادات Hadoop/Hive   -> hadoop/config/
ملاحظات تعليمية       -> docs/
اختبارات              -> tests/
```

لا تضع أبدًا بيانات مولّدة أو أسرارًا أو مخرجات محلية داخل هذه المجلدات.

---

<a id="common-tasks"></a>

## مهام شائعة

### تغيير قائمة الأسهم

عدّل `SYMBOLS` في [`market_pipeline/symbols_config.py`](market_pipeline/symbols_config.py). كل عنصر يحتاج `symbol` و `company_name` و `sector`.

هذه هي القائمة الوحيدة. القائمة `TICKERS` مبنية منها، فلا يوجد شيء آخر تحتاج مزامنته.

نقطتان بعدها:

- أول تشغيلة ناجحة **تستبدل** كل البيانات الموجودة ببيانات القائمة الجديدة.
- الملف [`scripts/query_hive.py`](scripts/query_hive.py) افتراضه `TSLA`. إذا حذفت `TSLA` فغيّر ذلك الافتراض أيضًا، وإلا سيرفع السكربت الخطأ `Unknown symbol: TSLA`.

### إيقاف المشروع مع الاحتفاظ بالبيانات

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml down
```

### إعادة ضبط كاملة

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml down -v
```

> الأمر `down -v` يحذف مجلدات Docker المخزّنة: بيانات HDFS، وتعريفات جداول Hive، وسجل تشغيلات Airflow، وسجلاته. **لا يمكن التراجع عن هذا.** استخدمه فقط عندما تريد البدء من نظافة تامة.

---

<a id="troubleshooting"></a>

## حل المشكلات

### Airflow يقول إن المفتاح مفقود

تأكد أن `.env` موجود ويحمل قيمة حقيقية لـ `ALPHAVANTAGE_API_KEY`. إذا عدّلت `.env` والمشروع يعمل، أوقفه وشغّله من جديد حتى تلتقط الحاويات القيمة الجديدة.

بديل آخر: أنشئ Airflow Variable باسم `ALPHAVANTAGE_API_KEY` من الواجهة. له الأولوية على `.env`.

### Alpha Vantage لا يرجع بيانات أسعار

افتح سجل المهمة الفاشلة في Airflow. السبب غالبًا حد الاستخدام أو مشكلة مؤقتة في الواجهة. المسار ينتظر أصلًا 15 ثانية بين الأسهم. انتظر قليلًا ثم أعد التشغيل — ولا تطلق عدة تشغيلات متتابعة لأن ذلك يزيد المشكلة سوءًا.

### Hive بلا صفوف

تحقق بهذا الترتيب:

1. هل المهام الأربع في Airflow كلها خضراء؟
2. هل يظهر `hdfs dfs -ls -R /warehouse/market` ملفات؟
3. هل يعرض `SHOW TABLES IN market;` الجدولين؟
4. هل يظهر سجل المهمة الفاشلة خطأ اتصال أو خطأ من الواجهة؟

### منفذ مستخدم مسبقًا

أوقف الخدمة التي تستخدمه، أو غيّر الجانب الأيسر من إعداد المنفذ في ملف Compose. مثلًا غيّر `8080:8080` إلى `8081:8080`، ثم افتح Airflow على المنفذ `8081`.

### فشل تثبيت الحزم على Python 3.13

أعد إنشاء البيئة الافتراضية بـ Python 3.11 أو 3.12. الحزمة PyArrow `16.1.0` ليس لها نسخة لـ Python 3.13.

---

<a id="limits"></a>

## الحدود والأمان

اعرف هذه النقاط قبل أن تثق بأي شيء هنا.

**الحجم**

- جهاز واحد، NameNode واحد و DataNode واحد، ونسخة واحدة من كل block في HDFS.
- Hive يستخدم محرك `mr` مع `mapreduce.framework.name=local`. لا يوجد YARN.

**الأمان — كله مقصود وللاستخدام المحلي فقط**

- صلاحيات ملفات HDFS معطّلة.
- Hive يستخدم `NOSASL`، أي بلا أي مصادقة.
- Airflow وقاعدتا PostgreSQL تستخدم كلمة المرور الافتراضية `airflow`.
- **لا تعرّض هذه الخدمات للإنترنت العام أبدًا.**

**صحة البيانات**

- كل تشغيلة تستبدل البيانات السابقة بالكامل، والاستبدال ليس ذريًا.
- الفحص النهائي ضعيف: يتأكد فقط أن كل سهم لديه صف *واحد على الأقل*. لا يفحص حداثة البيانات ولا الفجوات ولا منطقية الأسعار.

**الاختبارات**

- اختبارات الوحدة تستخدم بيانات محلية و mocks فقط. لا يوجد اختبار شامل مقابل الواجهة الحقيقية أو Hive يعمل.
- لا يوجد CI.

---

<a id="contributing"></a>

## المساهمة في المشروع

### قبل فتح pull request

شغّل الفحصين محليًا، فلا يوجد ما يشغّلهما نيابة عنك:

```powershell
.\.venv\Scripts\python.exe -m unittest
docker compose -f docker-compose.yml -f docker-compose.airflow.yml config --quiet
```

### الفروع والـ commits

- اعمل على فرع. الاصطلاح المتبع هو `agent/short-description`.
- اكتب رسائل commit تصف التغيير التقني: `Add dashboard summary cards` أو `Fix invalid date handling`. لا `update` ولا `fixes` ولا `wip`.
- اجعل كل pull request يحمل تغييرًا واحدًا مركّزًا.

### الكود

- اتبع الأسلوب الموجود في الملف الذي تعدّله. المشروع يستخدم دوال بسيطة، وثوابت على مستوى الوحدة للقيم الافتراضية، و `os.getenv` مع قيمة احتياطية للإعدادات.
- أضف اختبارًا في [`tests/test_market_transform.py`](tests/test_market_transform.py) لأي تغيير في منطق التحويل أو التحقق أو العملاء.
- أبقِ [`market_pipeline/symbols_config.py`](market_pipeline/symbols_config.py) المكان الوحيد الذي تُعرَّف فيه قائمة الأسهم.
- لا تضف اعتمادية إلا إذا كانت ضرورية فعلًا. وإذا أضفتها، ثبّت الإصدار بدقة في `requirements.txt`.

### التوثيق

- أضف مدخلًا تحت `[Unreleased]` في [`CHANGELOG.md`](CHANGELOG.md).
- حدّث [`README.md`](README.md) إذا غيّرت أمرًا أو منفذًا أو إعدادًا أو مخطط جدول.
- حدّث هذا الملف و[`README101.md`](README101.md) معًا إذا غيّرت *طريقة عمل* المشروع، لا فقط ما يفعله. **النسختان العربية والإنجليزية يجب أن تبقيا متطابقتين.**

### لا تفعل أبدًا

- لا ترفع `.env` ولا مفتاح واجهة حقيقيًا. إذا انكشف مفتاح، غيّره فورًا.
- لا ترفع المخرجات المولّدة — ملفات Parquet أو المخططات أو السجلات أو مجلدي `data/` و `artifacts/`. ملف `.gitignore` يمنعها أصلًا؛ لا تجبرها على الدخول.
- لا تضع بيانات اعتماد حقيقية في ملفات Compose. القيم المحلية `airflow`/`airflow` للاستخدام المحلي فقط.

---

<a id="glossary"></a>

## مسرد المصطلحات

| المصطلح | معناه في هذا المشروع |
| --- | --- |
| **DAG** | مخطط موجّه غير دوري — مصطلح Airflow لسير العمل. هنا: `market_daily_prices` |
| **Task** | خطوة واحدة داخل DAG. المشروع فيه أربع |
| **Trigger** | بدء تشغيلة واحدة من DAG يدويًا |
| **Backfill / catchup** | تشغيل DAG لتواريخ سابقة. **معطّل** هنا |
| **OHLCV** | Open و High و Low و Close و Volume — حقول السعر اليومية الخمسة |
| **Parquet** | صيغة ملفات عمودية للتحليلات. تخزّن مخططها بداخلها |
| **HDFS** | نظام ملفات Hadoop الموزّع — حيث تعيش ملفات Parquet |
| **NameNode** | خدمة HDFS التي تتتبع مواقع كل الملفات. واجهتها على المنفذ `9870` |
| **DataNode** | خدمة HDFS التي تخزّن كتل الملفات الفعلية |
| **WebHDFS** | واجهة HDFS من نوع REST على HTTP. المشروع يستخدمها بدل أداة `hdfs` |
| **Hive** | يضيف جداول SQL فوق ملفات HDFS |
| **Metastore** | قاعدة البيانات التي تحفظ تعريفات جداول Hive. تعمل على PostgreSQL هنا |
| **External table** | جدول Hive يؤدي حذفه إلى إزالة التعريف فقط، لا الملفات |
| **HiveServer2** | الخدمة التي تستقبل اتصالات SQL، على المنفذ `10000` |
| **Beeline** | عميل Hive لـ SQL من سطر الأوامر |
| **Thrift** | بروتوكول الشبكة الذي يستخدمه PyHive للوصول إلى HiveServer2 |
| **NOSASL** | وضع اتصال في Hive بلا مصادقة. للاستخدام المحلي فقط |
| **Ticker / symbol** | رمز السهم المختصر، مثل `TSLA` |

---

<a id="license"></a>

## الترخيص

**لم يُضف أي ملف ترخيص لهذا المشروع.**

بحسب قانون حقوق النشر، غياب الترخيص يعني افتراضيًا **جميع الحقوق محفوظة** — لا يجوز لأحد إعادة استخدام الكود أو تعديله أو توزيعه دون إذن صريح من صاحبه.

إذا أردت أن يتمكن الآخرون من التعلّم من المشروع أو البناء عليه، أضف ملف `LICENSE`. ورخصة MIT هي الخيار المعتاد لمشروع تعليمي أو مشروع في معرض الأعمال.

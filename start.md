# تشغيل المشروع من البداية إلى النهاية

دليل قصير ومباشر لتشغيل **Quant Pipeline** من الصفر حتى ظهور بيانات الأسعار في Hive.

- للتفاصيل اليومية الكاملة: [دليل التشغيل اليومي بالعربية](docs/arabic-startup-guide.md)
- لفهم المشروع بالكامل: [الدليل الكامل بالعربية](README101.ar.md)

مسار البيانات باختصار:

```text
Alpha Vantage API
  -> Python + pandas: جلب وتنظيف
  -> Parquet: ملفات محلية مؤقتة
  -> HDFS: التخزين
  -> Hive: استعلامات SQL
Airflow ينظّم كل الخطوات بالترتيب.
```

## المحتويات

- [المتطلبات قبل البدء](#requirements)
- [الخطوة 1 — تشغيل Docker Desktop](#step-1)
- [الخطوة 2 — ملف الإعدادات `.env`](#step-2)
- [الخطوة 3 — تشغيل الخدمات](#step-3)
- [الخطوة 4 — فحص حالة الخدمات](#step-4)
- [الخطوة 5 — تشغيل الـ DAG من Airflow](#step-5)
- [الخطوة 6 — التأكد أن البيانات وصلت](#step-6)
- [الخطوة 7 — الإيقاف](#step-7)
- [اختياري — بيئة Python المحلية](#python-env)
- [ملخص الأوامر](#summary)
- [مشاكل شائعة](#troubleshooting)

<a id="requirements"></a>

## المتطلبات قبل البدء

| المتطلب | السبب |
| --- | --- |
| Docker Desktop مع Linux containers | يشغّل Hadoop وHive وAirflow وPostgreSQL |
| اتصال إنترنت | تنزيل الصور وجلب بيانات الأسهم |
| مفتاح Alpha Vantage | مطلوب لجلب الأسعار |
| Python 3.11 أو 3.12 | اختياري — فقط للسكربتات والاختبارات المحلية |

المنافذ التالية يجب أن تكون فارغة: `8080` و`9870` و`8020` و`9083` و`10000` و`10002`.

> جميع الأوامر تُنفَّذ من جذر المشروع في PowerShell. وجود `-f` مرتين إلزامي لأن الحزمة موزّعة على ملفَي Compose.

<a id="step-1"></a>

## الخطوة 1 — تشغيل Docker Desktop

افتح Docker Desktop وانتظر حتى تصبح الحالة **Running**، ثم تحقّق:

```powershell
docker info --format '{{.ServerVersion}}'
```

إذا ظهر خطأ اتصال بـ Docker، فالمحرك لم يكتمل تشغيله بعد. انتظر ثم أعد الأمر.

<a id="step-2"></a>

## الخطوة 2 — ملف الإعدادات `.env`

أنشئ الملف من المثال الآمن (مرة واحدة فقط):

```powershell
Copy-Item .env.example .env
```

ثم افتحه وضع المفتاح الحقيقي:

```text
ALPHAVANTAGE_API_KEY=ضع_مفتاحك_الحقيقي_هنا
AIRFLOW_UID=50000
HDFS_USER=airflow
```

- `.env` محمي في `.gitignore` — لا ترفعه إلى Git أبدًا.
- لا تضع المفتاح في الكود أو التوثيق أو رسائل الـcommit.
- إذا عدّلت `.env` والحزمة تعمل، أوقفها وشغّلها مرة أخرى حتى تقرأ Airflow القيمة الجديدة.

<a id="step-3"></a>

## الخطوة 3 — تشغيل الخدمات

في أول تشغيل، أو بعد تعديل `requirements.txt` أو أي `Dockerfile`:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d --build
```

في التشغيلات التالية (أسرع، بدون إعادة بناء):

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d
```

أول بناء قد يستغرق عدة دقائق لتنزيل صور Hadoop وHive وAirflow. لا تشغّل أمرًا آخر بالتوازي.

<a id="step-4"></a>

## الخطوة 4 — فحص حالة الخدمات

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml ps -a
```

✅ معظم الخدمات يجب أن تكون `Up`.

⚠️ ظهور `hadoop-storage-init` و`airflow-init` بحالة `Exited (0)` **ليس خطأ** — هاتان خدمتان تهيئة تعمل مرة واحدة ثم تنتهي بنجاح.

<a id="step-5"></a>

## الخطوة 5 — تشغيل الـ DAG من Airflow

افتح [http://localhost:8080](http://localhost:8080) وسجّل الدخول:

```text
اسم المستخدم: airflow
كلمة المرور: airflow
```

ثم:

1. ابحث عن الـDAG باسم `market_daily_prices`.
2. ألغِ الإيقاف المؤقت — الـDAG **يُنشأ في وضع Paused افتراضيًا**.
3. اضغط **Trigger DAG**.
4. افتح **Grid** أو **Graph** وتابع حتى تصبح المهام الأربع خضراء.

ترتيب المهام:

```text
fetch_transform_write_parquet
  -> upload_parquet_to_hdfs
  -> create_hive_market_tables
  -> validate_hive_prices
```

| المهمة | ما تفعله |
| --- | --- |
| `fetch_transform_write_parquet` | يجلب الأسعار، ينظّفها، ثم يكتب ملفات Parquet محليًا |
| `upload_parquet_to_hdfs` | يرفع ملفات Parquet إلى HDFS |
| `create_hive_market_tables` | ينشئ قاعدة `market` وجدولَي Hive فوق ملفات HDFS |
| `validate_hive_prices` | يتحقق أن لكل رمز سهم صفوف أسعار |

مهمة الجلب بطيئة عن قصد: تنتظر 15 ثانية بين كل رمز وآخر لاحترام حدود Alpha Vantage المجانية.

الرموز الافتراضية هي `IBM` و`GOOGL` و`TSLA` و`NVDA`، ومصدرها الوحيد [market_pipeline/symbols_config.py](market_pipeline/symbols_config.py).

<a id="step-6"></a>

## الخطوة 6 — التأكد أن البيانات وصلت

ملفات HDFS:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec namenode hdfs dfs -ls -R /warehouse/market
```

يجب أن يظهر مجلدا `symbols` و`prices`.

جداول Hive:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec hiveserver2 beeline -u "jdbc:hive2://localhost:10000" -e "SHOW TABLES IN market;"
```

صفوف الأسعار:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec hiveserver2 beeline -u "jdbc:hive2://localhost:10000" -e "SELECT symbol, price_date, close FROM market.prices LIMIT 10;"
```

واجهات أخرى مفيدة:

| الواجهة | الرابط |
| --- | --- |
| HDFS NameNode | [http://localhost:9870](http://localhost:9870) |
| HiveServer2 (صفحة حالة فقط) | [http://localhost:10002](http://localhost:10002) |

<a id="step-7"></a>

## الخطوة 7 — الإيقاف

إيقاف عادي مع الاحتفاظ بكل البيانات:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml down
```

⚠️ إعادة ضبط كاملة — تحذف بيانات HDFS وتعريفات Hive وسجل Airflow بلا رجعة:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml down -v
```

<a id="python-env"></a>

## اختياري — بيئة Python المحلية

هذه الخطوة غير مطلوبة لمسار Docker. تحتاجها فقط لتشغيل الاختبارات أو السكربتات المساعدة.

⚠️ **الإصدار مهم:** استخدم Python 3.11 أو 3.12 فقط. الحزمة المثبّتة `pyarrow==16.1.0` لا تدعم Python 3.13، وسكربتات مثل `query_hive` و`chart_prices` ستفشل على بيئة 3.13.

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

الاختبارات وفحص إعداد Compose (الفحصان المطلوبان قبل أي commit):

```powershell
.\.venv\Scripts\python.exe -m unittest
docker compose -f docker-compose.yml -f docker-compose.airflow.yml config --quiet
```

سكربتات مساعدة بعد نجاح التشغيل:

```powershell
.\.venv\Scripts\python.exe -m scripts.query_hive      # يطبع أحدث 10 صفوف لسهم TSLA
.\.venv\Scripts\python.exe -m scripts.chart_prices    # يحفظ artifacts/charts/all_symbols_close.png
```

<a id="summary"></a>

## ملخص الأوامر

```powershell
# 1. شغّل Docker Desktop وانتظر حتى يصبح جاهزًا

# 2. شغّل الحزمة (أضف --build في أول مرة)
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d

# 3. تحقّق من الحالة
docker compose -f docker-compose.yml -f docker-compose.airflow.yml ps -a

# 4. افتح http://localhost:8080 ثم ألغِ إيقاف market_daily_prices وشغّله

# 5. تأكد من النتيجة
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec hiveserver2 beeline -u "jdbc:hive2://localhost:10000" -e "SELECT symbol, price_date, close FROM market.prices LIMIT 10;"

# 6. أوقف الخدمات عند الانتهاء
docker compose -f docker-compose.yml -f docker-compose.airflow.yml down
```

<a id="troubleshooting"></a>

## مشاكل شائعة

| المشكلة | الحل |
| --- | --- |
| خطأ اتصال بـ Docker | Docker Desktop غير جاهز — انتظر حتى تصبح حالته Running ثم أعد الأمر |
| Airflow يقول إن المفتاح مفقود | تأكد أن `.env` يحتوي مفتاحًا حقيقيًا، ثم `down` ثم `up -d` |
| Alpha Vantage لا يعيد بيانات | تجاوزت الحد المجاني — انتظر ولا تشغّل الـDAG مرات متتابعة |
| Hive بلا صفوف | تحقّق بالترتيب: المهام الأربع خضراء ← ملفات في `/warehouse/market` ← الجدولان موجودان ← سجل المهمة الفاشلة |
| المنفذ 8080 مستخدم | غيّر `8080:8080` إلى `8081:8080` في `docker-compose.airflow.yml` ثم افتح `http://localhost:8081` |
| فشل تثبيت الحزم | أنشئ البيئة بـ Python 3.11 أو 3.12، لا 3.13 |

## ملاحظات مهمة

- كل تشغيل يستبدل البيانات القديمة بالكامل، ولا يضيف الصفوف الجديدة فقط.
- الأسعار تُخزَّن في ملفات Parquet داخل HDFS فقط. قاعدتا PostgreSQL تخزّنان حالة Airflow وتعريفات Hive لا غير.
- هذا مشروع تعلّم محلي على جهاز واحد. لا تنشره على الإنترنت، وليس مصدرًا لأي نصيحة استثمارية.

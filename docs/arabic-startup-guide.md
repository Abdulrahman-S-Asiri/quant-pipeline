# دليل التشغيل اليومي بالعربية

هذا الدليل هو المرجع العملي لتشغيل مشروع **Quant Pipeline** في كل مرة. البنية الحالية للمشروع هي:

```text
Alpha Vantage API
  -> Python: جلب وتنظيف البيانات
  -> Parquet: ملفات تحليلية محلية مؤقتة
  -> HDFS: التخزين الدائم للملفات
  -> Hive: استعلامات SQL على ملفات HDFS

Airflow: ينظّم ويشغّل جميع الخطوات السابقة بالترتيب.
```

> Airflow لا يخزّن أسعار الأسهم. وظيفته تشغيل المهام ومراقبتها. البيانات النهائية موجودة في HDFS، وتُستعلم عبر Hive.

## قبل أول تشغيل فقط

### 1. شغّل Docker Desktop

افتح Docker Desktop وانتظر حتى تصبح حالته **Running**. يجب أن يكون محرك Linux containers مفعّلًا؛ جميع خدمات المشروع تعمل داخل حاويات Linux.

### 2. أنشئ ملف الإعدادات المحلي

من جذر المشروع، أنشئ ملف `.env` من المثال:

```powershell
Copy-Item .env.example .env
```

افتح الملف في محررك المفضل وأضف مفتاح Alpha Vantage الحقيقي:

```text
ALPHAVANTAGE_API_KEY=ضع_مفتاحك_الحقيقي_هنا
AIRFLOW_UID=50000
HDFS_USER=airflow
```

نقاط مهمة:

- لا تضع المفتاح الحقيقي في `README.md` أو ملفات التوثيق أو الكود.
- لا ترفع `.env` إلى Git؛ الملف محمي أصلًا في `.gitignore`.
- بدون المفتاح ستظهر مهمة الجلب في Airflow كفاشلة برسالة تطلب `ALPHAVANTAGE_API_KEY`.
- يمكن وضع المفتاح كـ Airflow Variable بالاسم نفسه، لكن ملف `.env` هو الإعداد الأبسط للمشروع المحلي.

### 3. التشغيل الأول أو بعد تعديل البنية

استخدم هذا الأمر أول مرة، أو بعد تغيير `airflow/Dockerfile` أو `requirements.txt` أو ملفات Docker Compose:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d --build
```

في أول تشغيل قد يستغرق تنزيل صور Hadoop وHive وAirflow عدة دقائق. لا تشغّل أمرًا ثانيًا بالتوازي؛ انتظر ثم تحقّق من الحالة بالأمر التالي.

## التشغيل اليومي في كل مرة

بعد الإعداد الأول، اتبع هذه الخطوات:

1. شغّل Docker Desktop وانتظر حتى يكتمل تشغيله.
2. افتح PowerShell داخل مجلد المشروع.
3. شغّل الخدمات من دون إعادة بناء الصور:

   ```powershell
   docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d
   ```

4. راقب حالة الخدمات:

   ```powershell
   docker compose -f docker-compose.yml -f docker-compose.airflow.yml ps
   ```

الخدمات المتوقعة هي:

| الخدمة | وظيفتها | الحالة المتوقعة |
| --- | --- | --- |
| `namenode` | مدير HDFS | `Up` |
| `datanode` | تخزين كتل HDFS | `Up` |
| `hive-metastore-db` | قاعدة بيانات تعريفات Hive | `Up (healthy)` |
| `hive-metastore` | خدمة تعريفات Hive | `Up` |
| `hiveserver2` | نقطة SQL لـ Hive | `Up` |
| `airflow-postgres` | بيانات Airflow الداخلية فقط | `Up (healthy)` |
| `airflow-webserver` | واجهة Airflow | `Up (healthy)` |
| `airflow-scheduler` | مشغّل المهام | `Up` |
| `airflow-init` | تهيئة Airflow لمرة واحدة | `Exited (0)` مقبول |

`airflow-init` ليس خطأ عندما تظهر حالته `Exited (0)`؛ هذا يعني أن التهيئة اكتملت بنجاح.

### بديل Windows

الملف التالي يشغّل أمر البناء نفسه من جذر المشروع:

```powershell
.\scripts\start-stack.bat
```

استخدمه عند أول تشغيل أو بعد تغييرات البنية. للتشغيل اليومي المعتاد، أمر `docker compose ... up -d` أخف وأسرع.

## فتح الواجهات

بعد أن تصبح الخدمات جاهزة، افتح:

| الواجهة | الرابط | الاستخدام |
| --- | --- | --- |
| Airflow | `http://localhost:8080` | تشغيل الـDAG ومتابعة السجلات |
| HDFS NameNode | `http://localhost:9870` | تصفّح ملفات HDFS |
| HiveServer2 | `http://localhost:10002` | حالة خدمة Hive |

بيانات الدخول المحلية الافتراضية إلى Airflow:

```text
اسم المستخدم: airflow
كلمة المرور: airflow
```

هذه بيانات محلية افتراضية؛ لا تستخدمها لخدمة منشورة على الإنترنت.

## تشغيل الـ Pipeline من Airflow

اسم الـDAG هو:

```text
market_daily_prices
```

لتشغيله يدويًا:

1. افتح Airflow ثم صفحة **DAGs**.
2. ابحث عن `market_daily_prices`.
3. ألغِ الإيقاف المؤقت إذا كان الـDAG في وضع **Paused**.
4. اضغط **Trigger DAG**.
5. افتح **Grid** أو **Graph** لمتابعة التنفيذ.
6. اضغط أي مهمة ثم **Logs** عند الحاجة إلى التفاصيل.

المهام تعمل بهذا الترتيب:

```text
fetch_transform_write_parquet
  -> upload_parquet_to_hdfs
  -> create_hive_market_tables
  -> validate_hive_prices
```

| المهمة | ما تفعله |
| --- | --- |
| `fetch_transform_write_parquet` | يجلب بيانات الأسهم، ينظفها، ثم ينشئ ملفات Parquet محليًا. |
| `upload_parquet_to_hdfs` | يرفع ملفات Parquet إلى HDFS. |
| `create_hive_market_tables` | ينشئ قاعدة `market` وجدولي Hive فوق بيانات HDFS. |
| `validate_hive_prices` | يتحقق من وجود صفوف أسعار لكل رمز سهم. |

الرموز الافتراضية هي `IBM` و`GOOGL` و`TSLA` و`NVDA`. المصدر الوحيد لتعديلها هو [market_pipeline/symbols_config.py](../market_pipeline/symbols_config.py).

## كيف تتأكد أن التشغيل نجح؟

اعتبر التشغيل ناجحًا فقط إذا تحققت كل النقاط التالية:

1. حالة الـDAG Run في Airflow هي **Success**.
2. المهام الأربع جميعها باللون الأخضر.
3. توجد ملفات داخل مسارات HDFS التالية:

   ```text
   /warehouse/market/symbols
   /warehouse/market/prices
   ```

   افحصها من PowerShell:

   ```powershell
   docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec namenode hdfs dfs -ls -R /warehouse/market
   ```

4. تظهر الجداول والبيانات في Hive:

   ```powershell
   docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec hiveserver2 beeline -u "jdbc:hive2://localhost:10000" -e "SHOW TABLES IN market;"
   ```

   ```powershell
   docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec hiveserver2 beeline -u "jdbc:hive2://localhost:10000" -e "SELECT symbol, price_date, close FROM market.prices LIMIT 10;"
   ```

5. اختياريًا، شغّل أداة الاستعلام المحلية:

   ```powershell
   .\.venv\Scripts\python.exe -m scripts.query_hive
   ```

6. اختياريًا، أنشئ الرسم الموحّد للأسعار:

   ```powershell
   .\.venv\Scripts\python.exe -m scripts.chart_prices
   ```

   تُحفظ الصور المولّدة داخل `artifacts/charts/` بدل جذر المشروع.

## الإيقاف وإعادة التشغيل

### إيقاف عادي مع الاحتفاظ بالبيانات

استخدم هذا عند انتهاء العمل اليومي:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml down
```

يبقي هذا الأمر مجلدات Docker (volumes)، لذلك تبقى بيانات HDFS وتعريفات Hive وسجل Airflow متاحة في التشغيل التالي.

### إعادة تشغيل الخدمات

إذا كانت الخدمات متوقفة، يكفي استخدام أمر التشغيل اليومي:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d
```

### إعادة ضبط كاملة — تحذير

استخدم الأمر التالي فقط إذا أردت حذف حالة المشروع المحلية والبدء من الصفر:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml down -v
```

سيحذف ذلك بيانات HDFS، وبيانات تعريف Hive، وقاعدة Airflow الداخلية، وسجلات Airflow. بعده تحتاج إلى تشغيل الخدمات ثم إعادة تشغيل الـDAG.

## الاختبارات المحلية

قبل تغيير كود الـpipeline أو بعده، شغّل الاختبارات:

```powershell
.\.venv\Scripts\python.exe -m unittest
```

وتحقّق من صحة إعداد Docker Compose:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml config --quiet
```

## المشاكل الشائعة

### Docker Desktop غير جاهز

إذا ظهر خطأ اتصال بـ Docker، افتح Docker Desktop وانتظر حتى يصبح جاهزًا، ثم أعد أمر التشغيل.

### مفتاح Alpha Vantage غير موجود

تأكد من وجود `.env` وأنه يحتوي على مفتاح حقيقي. بعد تعديل `.env` أعد إنشاء حاويات Airflow لتقرأ القيمة الجديدة:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml down
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d
```

### HDFS أو Hive لا تظهر في `ps`

في أول مرة قد تكون الصور ما زالت تُنزّل. انتظر قليلًا ثم نفّذ:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml ps
```

ولمعرفة سبب توقف خدمة محددة:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml logs --tail 100 hiveserver2
```

استبدل `hiveserver2` باسم الخدمة التي تريد فحصها.

### المنفذ 8080 مستخدم

غيّر الربط في `docker-compose.airflow.yml` من:

```text
8080:8080
```

إلى مثال مثل:

```text
8081:8080
```

ثم استخدم `http://localhost:8081` لفتح Airflow.

### فشل طلبات Alpha Vantage بسبب الحد المجاني

لا تشغّل الـDAG مرات كثيرة متتابعة. انتظر ثم أعد تشغيله؛ الـDAG يضيف انتظارًا بين الرموز لتقليل احتمال تجاوز الحد.

## ملخص سريع للتشغيل اليومي

```powershell
# 1. شغّل Docker Desktop أولًا

# 2. شغّل خدمات المشروع
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d

# 3. تأكد من الحالة
docker compose -f docker-compose.yml -f docker-compose.airflow.yml ps

# 4. افتح Airflow
# http://localhost:8080

# 5. شغّل market_daily_prices وتابع Grid حتى تصبح كل المهام خضراء

# 6. عند الانتهاء
docker compose -f docker-compose.yml -f docker-compose.airflow.yml down
```

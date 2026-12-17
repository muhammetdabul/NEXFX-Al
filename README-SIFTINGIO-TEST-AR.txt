NEXFX AI — حزمة اختبار الفوركس عبر SiftingIO (5 أزواج)
====================================================

هذه حزمة اختبار منفصلة. لا تستبدل index.html الأساسي ولا تغيّر خدمة Render الحالية.

المحتويات:
- index-sifting-test.html: واجهة اختبار مستقلة.
- server.py: نسخة الخادم الأصلي المطلوبة بجانب طبقة الربط.
- server_sifting.py: إضافة SiftingIO لبيانات الفوركس فقط.
- requirements-sifting.txt: اعتماد WebSocket.

الأزواج الخمسة: EURUSD, GBPUSD, USDJPY, USDCHF, AUDUSD.
الفريمات: 1m, 5m, 15m, 30m, 1h, 4h, 1d.
4h يُجمع من شموع 1h حقيقية. لا تُنشأ أسعار أو شموع وهمية.

مهم قبل الاختبار:
1) أنشئ فرع GitHub تجريبياً باسم test-siftingio ولا ترفع إلى main.
2) ضع ملفات هذه الحزمة في جذر الفرع التجريبي فقط.
3) أنشئ خدمة Web Service جديدة في Render مرتبطة بفرع test-siftingio؛ لا تعدّل خدمة NEXFX-AI الحالية.
4) Build Command: pip install -r requirements-sifting.txt
5) Start Command: python server_sifting.py
6) أضف Environment Variable باسم SIFTINGIO_API_KEY وقيمته المفتاح السري. لا تضع المفتاح في HTML أو GitHub.
7) إذا احتاجت الخدمة NEXFX_HOSTS، أضف نطاق خدمة Render التجريبية فقط دون https://.
8) بعد النشر، افتح /health على الخدمة التجريبية. يجب أن يوضح أن SiftingIO adapter مفعّل وأن المفتاح مضبوط، دون كشف قيمته.
9) ضع رابط خدمة Render التجريبية في أول ملف HTML مكان القيمة الفارغة في window.NEXFX_API_BASE، ثم افتح الصفحة للاختبار.

الاختبار غير مضمون قبل تشغيل الخدمة والتحقق من استجابة SiftingIO الفعلية. لم يتم اختبار المفتاح أو الأسعار الحية ضمن تجهيز هذه الحزمة.

للتراجع بعد التجربة: احذف خدمة Render التجريبية وفرع test-siftingio فقط. لا تحذف خدمة Render الأصلية أو فرع main.

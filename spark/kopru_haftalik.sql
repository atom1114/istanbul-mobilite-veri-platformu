-- Oturum 6 | Ödev: bir hafta önceyle karşılaştırma
-- Bu dosyayı siz dolduruyorsunuz. Çalıştırma, terminalde depo kökünden:
--   bash oturumlar/06/spark.sh -f spark/kopru_haftalik.sql
-- Dosya kendi başına çalışır: ikinci kez çalıştığında aynı tabloyu verir.

-- Adım 1. lake.gold.kopru_haftalik tablosu
-- Kaynak: lake.gold.kopru_saatlik. Her köprü, gün ve saat için bir satır. Kolonlar:
--   kopru, tarih, saat, ort_arac  kaynak tablodaki gibi
--   gecen_hafta                   aynı köprüde, 7 gün önce, aynı saatteki ort_arac
--   fark                          ort_arac - gecen_hafta, bir ondalıkla
-- 7 gün önceki satırı olmayan satırlar tabloya girmez.

CREATE OR REPLACE TABLE lake.gold.kopru_haftalik
USING iceberg
AS
SELECT b.kopru, b.tarih, b.saat, b.ort_arac,
       g.ort_arac AS gecen_hafta,
       round(b.ort_arac - g.ort_arac, 1) AS fark
FROM lake.gold.kopru_saatlik b
JOIN lake.gold.kopru_saatlik g
  ON b.kopru = g.kopru
 AND b.saat = g.saat
 AND g.tarih = date_sub(b.tarih, 7);
-- Adım 2. Bakım ekibinin sorusu: gece 03.00'te trafiği haftadan haftaya en çok oynayan köprü
-- Her köprü için saat 3 satırlarında fark'ın mutlak değerinin ortalaması (abs), büyükten küçüğe.
SELECT kopru, round(avg(abs(fark)), 1) AS ort_oynama
FROM lake.gold.kopru_haftalik
WHERE saat = 3
GROUP BY kopru
ORDER BY ort_oynama DESC;

-- Performans notu. Her sorunun altındaki Cevap satırını doldurun; satırlar -- ile başlar.
-- 1. Spark Adım 1'deki join için hangi stratejiyi seçti? Planın hangi satırında gördünüz, neden bu stratejiyi seçti?
-- Cevap: BroadcastHashJoin seçti. Planda "BroadcastHashJoin [kopru, saat, date_sub(tarih, 7)], [kopru, saat, tarih], Inner, BuildRight"
-- satırı ve altında g tarafının "BroadcastExchange" satırı var. Join'e giren lake.gold.kopru_saatlik tablosu .files
-- tablosuna göre yalnızca 1 dosya ve 207.2 KB; bu boyut Spark'ın broadcast eşiğinin çok altında olduğu için küçük taraf (g)
-- bütün executor'lara kopyalanıyor ve büyük taraf shuffle ile sıralanmadan, kendi yerinde eşleştiriliyor.
-- 2. lake.gold.kopru_haftalik kaç dosyadan oluşuyor? Bu tabloya partition ekler miydiniz? Neden?
-- Cevap:Tablo 1 dosyadan oluşuyor; dosya 260.9 KB. Partition eklemezdim: tablo zaten küçük (37.226 satır), tek dosya yeterli.
-- Partition ekleyince (örneğin aya göre) tablo her partition için ayrı küçük dosyalara bölünür, dosya sayısı artar ve dosya
-- başına düşen veri azalır; Uygulama 4'te de gördüğümüz gibi küçük tabloda partition okuma maliyetini düşürmez, sadece
-- dosya sayısını ve metadata yükünü artırır. Partition ancak tablo büyüyüp sorgular belirli bir aralığı okuduğunda işe yarar.
-- 3. Adım 2'nin sonucuna göre bakım ekibi geçen haftanın gece trafiğine hangi köprüde en az güvenebilir?
-- Cevap:Yavuz Sultan Selim Köprüsü. Gece 03.00'te haftadan haftaya ortalama 13.1 araç oynuyor; diğer köprüler 4.5 ile 7.2
-- arasında (Haliç 7.2, 15 Temmuz Şehitler 6.0, Fatih Sultan Mehmet 5.5, Galata 4.5), yani geçen haftanın değeri burada en az güvenilir.
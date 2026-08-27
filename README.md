## 1. Topic
<p align="left">
  <img src="./assets-markdown/topic.png" alt="Topic" width="50%">
</p>

- saat kita mengirim data (pesan, event) ke kafka, kita akan mengirim data tersebut ke dalam topic
- misal kita ada topic order, nanti siapapun yang butuh data order tersebut, misal service logistic dan service payment, maka dia akan mengambil dari topic order

## 2. Log
- data di topic disimpan dalam format log
- log adalah cara menyimpan yang paling sederhana, yaiu append-only (hanya bertambah), berurutan sesuai dengan urutan data masuk
- setiap data yang disimpan dalam topic, maka data akan bertambah pada urutan terakhir
- hal ini membuat proses menyimpan data di kafka sangat cepat, karena hanya menyimpan data di bagian akhir saja

## 3. Message
- data yang kita kirim ke topic di kafka disebut message
- message merupakan data dengan struktur yang sudah ditentukan oleh kafka
- struktur message 
    - topic, adalah nama topic untuk menyimpan message
    - partition, adalah nomor partisi untuk menyimpan message
    - header, adalah informasi tambahan untuk message
    - key, adalah id untuk message, key ini bukan seperti primary key di database, key di kafka boleh sama antar message
    - value adalah isi data dalam message

<p align="left">
  <img src="./assets-markdown/message.png" alt="Message" width="20%">
</p>

## 4. Producer
- producer adalah pihak yang mengirim message ke kafka
- setiap mengirim message ke kafka, maka akan disimpan di urutan paling akhir

## 5. Consumer
- consumer adalah aplikasi yang membaca data dari kafka
- membaca data dari topic kafka akan dilakukan secara berurutan dari nomor message paling awal sampai paling akhir

## 6. Consumer Group
- saat consumer membaca data dari topic, maka consumer perlu menentukan consumer group yang digunakan
- jika tidak menyebutkan consumer group, maka secara otomatis akan dibuatkan baru oleh kafka
- namun best practice, selalu sebutkan consumer group
- biasanya consumer group menggunakan nama aplikasi yang menjadi consumer nya

## 7. Tanpa Menyebutkan Consumer Group
- jika tidak menyebutkan consumer group, secara otomatis akan dibuatkan consumer group baru
- dan saat membaca data dari topic, kafka hanya akan memberikan data ke consumer dengan consumer group secara unik, artinya tidak akan diberikan dua kali ke consumer yang menggunakan consumer group yang sama
- jika consumer group berbeda-beda maka secara otomatis data akan diterima berkali-kali

<p align="left">
  <img src="./assets-markdown/tanpa_consumer_group.png" alt="without consumer group" width="50%">
</p>

- misal contoh diatas, karena service payment di server 1, 2, 3 tidak dibuatkan consumer group, maka kafka akan mengirim data ke semua service payment
- dan ini berbahaya karena ada duplikasi data yang akan di proses oleh service payment

## 8. Menggunakan Consumer Group
- jika consumer menggunakan consumer group, maka consumer-consumer yang menggunakan consumer group yang sama akan dianggap satu kesatuan
- oleh karena itu, data tidak akan dikirim berkali-kali kesemua consumer, melainkan hanya sekali ke consumer group (consumer akan dipilih dari consumer group yang sama, dari sistem partition)
- dengan begitu, kita tidak akan menerima data berkali-kali

<p align="left">
  <img src="./assets-markdown/menggunakan_consumer_group.png" alt="menggunakan consumer group" width="50%">
</p>

## 9. Offset
- kafka menyimpan informasi data terakhir yang dibaca dengan sebutan offset
- saat pertama kali consumer berjalan, data offset tidak ada, oleh karena itu kita harus menentukan mau membaca data dari awal (--from-beginning), atau dari data baru
- namun ketika consumer berjalan, lalu membaca data, makan consumer akan menyimpan informasi offset (data terakhir yang dibaca), dengan begitu ketika aplikasi consumer dihentikan, lalu dijalankan ulang, maka consumer bisa mendapatkan informasi offset terakhir, dan melanjutkan membaca data dari offset terakhir
- informasi offset disimpan dengan informasi consumer group, yang artinya jika kita menjalankan consumer dengan consumer group yang berbeda, maka informasi offset otomatis akan hilang

## 10. Partition
- saat kita membuat topic, kafka akan menyimpan data topic tersebut dalam partition. dan jumlah partition secara default adalah 1
- partition di kafka hanya bisa dibaca oleh 1 consumer, disinilah jawaban kenapa data yang kita kirim di awal selalu diterima oleh 1 consumer, tidak pernah berpindah ke consumer lain, sampai consumer tersebut dihentikan, baru data akan berpindah ke consumer lainnya
- kafka bisa menyimpan data topic dalam beberapa partisi
- dengan begitu kita bisa membuat beberapa consumer bekerja, karena ada cukup partisi yang bisa dibaca oleh consumer

## 11. Routing
- Saat kita mengirim data ke topic, bagaimana cara menentukan partition mana yang akan digunakan untuk menyimpan data?
- Penentuan partition ditentukan oleh **message key** yang kita kirim (jika key disertakan).
- Kafka akan melakukan proses hashing terhadap key tersebut, sehingga key yang sama akan selalu diarahkan ke partition yang sama.
- Dengan adanya key ini, urutan (ordering) data yang saling berkaitan dapat tetap terjaga karena seluruh event dengan key yang sama diproses pada partition yang sama.
- Misalnya pada aplikasi e-commerce, semua event dengan `order_id = ORD-123` seperti `OrderCreated`, `PaymentSuccess`, dan `OrderCompleted` akan selalu masuk ke partition yang sama. Dengan begitu consumer akan memproses event tersebut sesuai urutan pengirimannya dan tidak tertukar dengan order lain.

## 12. Error Handling in Kafka
Kafka mendukung beberapa pola penanganan kesalahan.

### fail fast 

Konsep: Kalau ada error saat memproses message, stop total — consumer berhenti konsumsi (tidak mark offset, tidak lanjut ke message berikutnya). Cocok untuk kasus di mana strict ordering wajib, atau error menandakan kondisi yang tidak boleh dilewati begitu saja (misal data korup yang bisa merusak state downstream).

Trade-off: Satu message bermasalah bisa bikin seluruh partition macet total sampai ada intervensi manual (fix bug, skip offset manual, dsb).

```bash
func (h *ConsumerGroupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case message, ok := <-claim.Messages():
			if !ok {
				return nil
			}

			if err := h.Handler(message); err != nil {
				log.Error().
					Err(err).
					Int32("partition", message.Partition).
					Int64("offset", message.Offset).
					Msg("Fatal error processing message, stopping consumer")

				// tidak mark offset, langsung return error
				// -> consumer group akan trigger rebalance/restart
				// -> saat restart, message ini akan diproses ulang dari offset yang sama
				return err
			}

			session.MarkMessage(message, "")

		case <-session.Context().Done():
			return nil
		}
	}
}
```

Catatan: return error dari ConsumeClaim akan membuat Sarama keluar dari claim tersebut. Biasanya dikombinasikan dengan logic di ConsumeTopic supaya consumerGroup.Consume() tidak langsung retry infinite loop tanpa jeda (circuit breaker / alerting supaya ada yang notice & fix manual).

### silence ignore

Konsep: Error di-log (atau bahkan tidak sama sekali), tapi consumer tetap lanjut ke message berikutnya seolah-olah tidak terjadi apa-apa. Ini sebenarnya pola yang paling berisiko, tapi kadang dipakai untuk kasus di mana data yang gagal memang tidak kritikal (misal event analytics/tracking yang boleh drop sesekali) dan availability lebih penting daripada completeness.

```bash
func (h *ConsumerGroupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case message, ok := <-claim.Messages():
			if !ok {
				return nil
			}

			if err := h.Handler(message); err != nil {
				// hanya log level Warn/Debug, tidak dianggap kegagalan sistem
				log.Warn().
					Err(err).
					Int32("partition", message.Partition).
					Int64("offset", message.Offset).
					Msg("Ignoring message processing error")
			}

			// tetap mark, offset lanjut, data yang gagal hilang permanen
			session.MarkMessage(message, "")

		case <-session.Context().Done():
			return nil
		}
	}
}
```

Ini persis kondisi kode di website-toko-sayur (tanpa retry) — cocok dipakai sadar dan sengaja, bukan karena lupa handle. Kalau dipakai untuk data penting (transaksi, payment, dsb), ini jadi bug, bukan design choice.

### dead letter queues

Konsep: Kalau gagal (setelah retry opsional), message tidak dibuang, tapi dikirim ke topic lain (topic.dlq) lengkap dengan metadata error-nya, lalu tetap mark offset supaya consumer lanjut jalan. Message yang gagal bisa diproses ulang nanti secara manual/otomatis dari topic DLQ tanpa mengganggu throughput consumer utama. Ini pola paling balance antara availability dan no data loss.

```bash
func (h *ConsumerGroupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case message, ok := <-claim.Messages():
			if !ok {
				return nil
			}

			if err := h.Handler(message); err != nil {
				log.Error().
					Err(err).
					Int32("partition", message.Partition).
					Int64("offset", message.Offset).
					Msg("Failed to process message, sending to DLQ")

				if dlqErr := h.sendToDLQ(message, err); dlqErr != nil {
					// kalau DLQ pun gagal, ini baru benar-benar darurat
					log.Error().Err(dlqErr).Msg("Failed to send message to DLQ")
				}
			}

			// tetap lanjut, karena message sudah "diamankan" di DLQ
			session.MarkMessage(message, "")

		case <-session.Context().Done():
			return nil
		}
	}
}

func (h *ConsumerGroupHandler) sendToDLQ(message *sarama.ConsumerMessage, procErr error) error {
	dlqMessage := &sarama.ProducerMessage{
		Topic: message.Topic + ".dlq",
		Key:   sarama.ByteEncoder(message.Key),
		Value: sarama.ByteEncoder(message.Value),
		Headers: []sarama.RecordHeader{
			{Key: []byte("error"), Value: []byte(procErr.Error())},
			{Key: []byte("original_topic"), Value: []byte(message.Topic)},
			{Key: []byte("original_partition"), Value: []byte(fmt.Sprintf("%d", message.Partition))},
			{Key: []byte("original_offset"), Value: []byte(fmt.Sprintf("%d", message.Offset))},
		},
	}

	_, _, err := h.DLQProducer.SendMessage(dlqMessage)
	return err
}
```

DLQProducer di sini adalah sarama.SyncProducer terpisah yang di-inject ke ConsumerGroupHandler saat inisialisasi.
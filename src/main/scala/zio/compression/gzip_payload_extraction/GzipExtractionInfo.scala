package zio.compression.gzip_payload_extraction

case class GzipExtractionInfo(
  crc: Int = 0,
  originalSize: Int = 0,
  compressedSize: Int = 0
)

docker ps --format "table {{.Names}}\t{{.Status}}"


# 1. Her şeyi kapat
docker compose down

# 2. Tekrar başlat
docker compose up -d

# 3. Hazır mı kontrol et
docker ps --format "table {{.Names}}\t{{.Status}}"
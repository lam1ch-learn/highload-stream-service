# Итоговый проект

Сервис принимает события устройств, считает среднее по окну в 50 значений для каждого устройства и помечает отклонение больше двух стандартных отклонений. Результат кладётся в Redis, метрики собирает Prometheus; HPA следит за CPU. Зависимости Go лежат в `vendor`, поэтому Docker-образ собирается без скачивания модулей.

## Локальная проверка

Из этой папки запустите `docker compose up --build -d`, затем отправьте событие:

```bash
curl -X POST http://localhost:8081/analyze -H 'Content-Type: application/json' -d '{"device_id":"sensor-1","cpu":24,"rps":480}'
curl 'http://localhost:8081/latest?device_id=sensor-1'
curl http://localhost:8081/metrics
```

## Kubernetes

Окружение `служебное/cluster-env.sh` использует отдельный профиль Minikube и отдельный kubeconfig. После запуска кластера соберите образ и загрузите его в Minikube. Включите ingress и metrics-server; дождитесь контроллера ingress, затем примените манифесты. Prometheus, Grafana и Alertmanager ставятся локальным Helm-чартом.

```bash
export KUBECONFIG="$PWD/.kubeconfig-highload"
minikube start --profile=highload --driver=docker --cpus=2 --memory=4096
docker build -t stream-service:local .
minikube image load stream-service:local --profile=highload
minikube addons enable ingress --profile=highload
minikube addons enable metrics-server --profile=highload
kubectl -n ingress-nginx rollout status deployment/ingress-nginx-controller
kubectl apply -f k8s/namespace.yaml -f k8s/config.yaml -f k8s/redis.yaml -f k8s/app.yaml
grafana_password="$(openssl rand -base64 24)"
printf '%s\n' "$grafana_password" | kubectl create secret generic grafana-admin -n highload --from-file=password=/dev/stdin --dry-run=client -o yaml | kubectl apply -f -
printf 'Grafana login: admin\nPassword: %s\n' "$grafana_password"
helm upgrade --install local-monitoring charts/monitoring -n highload
```

Нагрузочный сценарий запускается внутри кластера манифестом `k8s/locust-job.yaml`, чтобы port-forward не ограничивал 500 параллельных соединений. 50 пользователей по 10 запросов в секунду дают цель около 500 RPS.

**Для проверки:** `go test ./...`, затем отправьте события на `/analyze`, прочитайте `/latest` и смотрите `/metrics`. Для нагрузочного теста примените `kubectl apply -f k8s/locust-job.yaml`; результат доступен через `kubectl -n highload logs job/locust`. Удаление временного окружения описано в `служебное/ОКРУЖЕНИЕ.md`.

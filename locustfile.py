from locust import HttpUser, constant_throughput, task


class StreamUser(HttpUser):
    wait_time = constant_throughput(10)

    @task
    def submit_event(self):
        self.client.post(
            "/analyze",
            json={"device_id": "device-1", "cpu": 24.0, "rps": 480.0},
            name="POST /analyze",
        )

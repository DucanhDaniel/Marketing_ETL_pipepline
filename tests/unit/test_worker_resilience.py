import unittest
from unittest.mock import patch, MagicMock
import os

class TestWorkerResilience(unittest.TestCase):
    """
    Kiểm tra kịch bản phục hồi và khả năng chịu lỗi (Resilience)
    khi MongoDB hoặc Redis gặp sự cố, đảm bảo Healthcheck Celery không bị crash.
    """

    def test_tasks_modular_import_without_db(self):
        """
        Kịch bản 1: Khi MongoDB hoàn toàn không kết nối được (mô phỏng lỗi Name or service not known)
        Việc import module workers.tasks_modular KHÔNG ĐƯỢC ném ra ngoại lệ ServerSelectionTimeoutError.
        """
        # Giả lập MongoDbClient ném exception khi khởi tạo (giống như khi Mongo down)
        with patch("workers.tasks_modular.MongoDbClient", side_effect=Exception("mongo:27017: Name or service not known")):
            import workers.tasks_modular as tm
            # Reset biến singleton _db_client để test
            tm._db_client = None
            
            client = tm.get_db_client()
            self.assertIsNone(client, "get_db_client() phải trả về None thay vì làm sập tiến trình")

    def test_celery_app_loading_without_db(self):
        """
        Kịch bản 2: Mô phỏng lệnh Celery Healthcheck:
        celery -A workers.tasks_modular.celery_app inspect ping
        Celery phải load được celery_app mà không bị crash dù DB down.
        """
        with patch("workers.tasks_modular.MongoDbClient", side_effect=Exception("Connection refused")):
            import workers.tasks_modular as tm
            tm._db_client = None
            
            from celery.app.utils import find_app
            app = find_app("workers.tasks_modular.celery_app")
            self.assertIsNotNone(app)
            self.assertEqual(app.main, "tasks")

    def test_get_db_client_success_when_mongo_available(self):
        """
        Kịch bản 3: Khi MongoDB hoạt động bình thường, get_db_client() phải khởi tạo và cache lại.
        """
        mock_mongo_instance = MagicMock()
        mock_mongo_instance.client.admin.command.return_value = {"ok": 1}
        
        with patch("workers.tasks_modular.MongoDbClient", return_value=mock_mongo_instance):
            import workers.tasks_modular as tm
            tm._db_client = None
            
            client = tm.get_db_client()
            self.assertEqual(client, mock_mongo_instance)
            
            # Lần gọi thứ 2 phải trả về instance đã cache
            client_second = tm.get_db_client()
            self.assertEqual(client_second, mock_mongo_instance)

    def test_getattr_db_client_backward_compatibility(self):
        """
        Kịch bản 4: Kiểm tra tính tương thích ngược khi truy cập `tm.db_client`.
        """
        mock_mongo_instance = MagicMock()
        mock_mongo_instance.client.admin.command.return_value = {"ok": 1}
        
        with patch("workers.tasks_modular.MongoDbClient", return_value=mock_mongo_instance):
            import workers.tasks_modular as tm
            tm._db_client = None
            
            # Truy cập trực tiếp qua attribute db_client
            client = tm.db_client
            self.assertEqual(client, mock_mongo_instance)

    def test_docker_compose_syntax(self):
        """
        Kịch bản 5: Đảm bảo docker-compose.yml cú pháp hợp lệ và có cấu hình mới.
        """
        import yaml
        with open("docker-compose.yml", "r", encoding="utf-8") as f:
            compose_config = yaml.safe_load(f)
            
        services = compose_config.get("services", {})
        
        # Kiểm tra mongo ports
        self.assertIn("127.0.0.1:27017:27017", services["mongo"]["ports"])
        # Kiểm tra redis ports
        self.assertIn("127.0.0.1:6379:6379", services["redis"]["ports"])
        
        # Kiểm tra depends_on của worker
        worker_deps = services["worker"]["depends_on"]
        self.assertEqual(worker_deps["redis"]["condition"], "service_healthy")
        self.assertEqual(worker_deps["mongo"]["condition"], "service_healthy")

        # Kiểm tra depends_on của api
        api_deps = services["api"]["depends_on"]
        self.assertEqual(api_deps["redis"]["condition"], "service_healthy")
        self.assertEqual(api_deps["mongo"]["condition"], "service_healthy")


if __name__ == "__main__":
    unittest.main()

import time
import logging
from abc import ABC, abstractmethod
from typing import Dict, List, Optional, Any
import requests

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


# 1. Базовий інтерфейс репозиторію
class TrialRepository(ABC):
    @abstractmethod
    def get_trial(self, trial_id: str) -> Optional[Dict[str, Any]]:
        pass

    @abstractmethod
    def save_trial(self, trial_data: Dict[str, Any]) -> bool:
        pass


# 2. HTTP-клієнт (реальний репозиторій через requests)
class HttpTrialRepository(TrialRepository):
    def __init__(self, base_url: str, timeout: float = 5.0):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.session = requests.Session()

    def get_trial(self, trial_id: str) -> Optional[Dict[str, Any]]:
        url = f"{self.base_url}/trials/{trial_id}"
        try:
            response = self.session.get(url, timeout=self.timeout)
            response.raise_for_status()
        except requests.exceptions.Timeout:
            logger.error(f"Таймаут під час запиту картки {trial_id}")
            raise
        except requests.exceptions.ConnectionError:
            logger.error(f"Помилка з'єднання під час запиту картки {trial_id}")
            raise
        except requests.exceptions.HTTPError as e:
            logger.error(f"HTTP помилка {e.response.status_code} для картки {trial_id}")
            return None
        else:
            logger.info(f"Картку {trial_id} успішно отримано із сервера.")
            return response.json()
        finally:
            logger.debug(f"Завершено спробу GET {url}")

    def save_trial(self, trial_data: Dict[str, Any]) -> bool:
        url = f"{self.base_url}/trials"
        try:
            response = self.session.post(url, json=trial_data, timeout=self.timeout)
            response.raise_for_status()
        except requests.RequestException as e:
            logger.error(f"Не вдалося надіслати картку на сервер: {e}")
            raise
        else:
            logger.info(f"Картку {trial_data.get('id')} успішно збережено на сервері.")
            return True
        finally:
            logger.debug(f"Завершено спробу POST {url}")


# 3. Базовий Decorator
class TrialRepositoryDecorator(TrialRepository):
    def __init__(self, wrapped: TrialRepository):
        self._wrapped = wrapped

    def get_trial(self, trial_id: str) -> Optional[Dict[str, Any]]:
        return self._wrapped.get_trial(trial_id)

    def save_trial(self, trial_data: Dict[str, Any]) -> bool:
        return self._wrapped.save_trial(trial_data)


# 4. Декоратор 1: Логування (LoggingDecorator)
class LoggingDecorator(TrialRepositoryDecorator):
    def get_trial(self, trial_id: str) -> Optional[Dict[str, Any]]:
        logger.info(f"[LOG] Запит картки id={trial_id}")
        start = time.time()
        try:
            return super().get_trial(trial_id)
        finally:
            elapsed = time.time() - start
            logger.info(f"[LOG] get_trial({trial_id}) завершено за {elapsed:.3f} сек")

    def save_trial(self, trial_data: Dict[str, Any]) -> bool:
        logger.info(f"[LOG] Збереження картки id={trial_data.get('id')}")
        return super().save_trial(trial_data)


# 5. Декоратор 2: Кешування (CachingDecorator)
class CachingDecorator(TrialRepositoryDecorator):
    def __init__(self, wrapped: TrialRepository):
        super().__init__(wrapped)
        self._cache: Dict[str, Dict[str, Any]] = {}

    def get_trial(self, trial_id: str) -> Optional[Dict[str, Any]]:
        if trial_id in self._cache:
            logger.info(f"[CACHE] Картку {trial_id} взято з кешу.")
            return self._cache[trial_id]

        data = super().get_trial(trial_id)
        if data is not None:
            self._cache[trial_id] = data
        return data

    def save_trial(self, trial_data: Dict[str, Any]) -> bool:
        trial_id = trial_data.get("id")
        result = super().save_trial(trial_data)
        if result and trial_id:
            self._cache[trial_id] = trial_data
        return result


# 6. Декоратор 3: Повтори запитів (RetryDecorator)
class RetryDecorator(TrialRepositoryDecorator):
    def __init__(self, wrapped: TrialRepository, max_retries: int = 3, delay: float = 1.0):
        super().__init__(wrapped)
        self.max_retries = max_retries
        self.delay = delay

    def get_trial(self, trial_id: str) -> Optional[Dict[str, Any]]:
        for attempt in range(1, self.max_retries + 1):
            try:
                return super().get_trial(trial_id)
            except requests.RequestException as e:
                logger.warning(f"[RETRY] Спроба {attempt}/{self.max_retries} для get_trial({trial_id}) не вдалася: {e}")
                if attempt == self.max_retries:
                    raise
                time.sleep(self.delay)
        return None

    def save_trial(self, trial_data: Dict[str, Any]) -> bool:
        for attempt in range(1, self.max_retries + 1):
            try:
                return super().save_trial(trial_data)
            except requests.RequestException as e:
                logger.warning(f"[RETRY] Спроба {attempt}/{self.max_retries} для save_trial не вдалася: {e}")
                if attempt == self.max_retries:
                    raise
                time.sleep(self.delay)
        return False


# 7. Головний декоратор: Офлайн-режим (черга + синхронізація)
class OfflineSyncDecorator(TrialRepositoryDecorator):
    def __init__(self, wrapped: TrialRepository):
        super().__init__(wrapped)
        self._queue: List[Dict[str, Any]] = []
        self._local_storage: Dict[str, Dict[str, Any]] = {}

    def get_trial(self, trial_id: str) -> Optional[Dict[str, Any]]:
        try:
            data = super().get_trial(trial_id)
        except requests.RequestException:
            logger.warning(f"[OFFLINE] Немає зв'язку. Шукаємо картку {trial_id} у локальному сховищі.")
            return self._local_storage.get(trial_id)
        else:
            if data is not None:
                self._local_storage[trial_id] = data
            return data

    def save_trial(self, trial_data: Dict[str, Any]) -> bool:
        trial_id = trial_data.get("id")
        if trial_id:
            self._local_storage[trial_id] = trial_data

        try:
            return super().save_trial(trial_data)
        except requests.RequestException:
            logger.warning(f"[OFFLINE] Немає зв'язку. Картку {trial_id} додано до черги синхронізації.")
            self._queue.append(trial_data)
            return False

    def sync(self) -> None:
        """Намагається надіслати всі накопичені в черзі зміни на сервер."""
        if not self._queue:
            logger.info("[SYNC] Черга порожня, синхронізація не потрібна.")
            return

        logger.info(f"[SYNC] Починаємо синхронізацію. У черзі: {len(self._queue)} шт.")
        remaining: List[Dict[str, Any]] = []

        for item in self._queue:
            try:
                super().save_trial(item)
            except requests.RequestException:
                logger.error(f"[SYNC] Не вдалося синхронізувати картку {item.get('id')}. Залишаємо в черзі.")
                remaining.append(item)
            else:
                logger.info(f"[SYNC] Картку {item.get('id')} успішно синхронізовано.")

        self._queue = remaining

if __name__ == "__main__":
    # 1. Базовий HTTP-клієнт із недоступною адресою (імітація відсутності мережі)
    base_repo = HttpTrialRepository(base_url="https://api.example-farma.local")

    # 2. Обгортаємо шарами (Decorator) без зміни базового класу: Http -> Retry -> OfflineSync -> Cache -> Logging
    repo = RetryDecorator(base_repo, max_retries=2, delay=0.5)
    offline_repo = OfflineSyncDecorator(repo)
    cached_repo = CachingDecorator(offline_repo)
    client = LoggingDecorator(cached_repo)

    # 3. Зберігаємо картку за відсутності мережі - вона потрапить в офлайн-чергу
    trial = {"id": "TR-101", "drug": "Aspirin-X", "status": "approved"}
    print("\n--- ЕТАП 1: Збереження в офлайн-режимі ---")
    client.save_trial(trial)

    # 4. Читаємо картку (повернеться з локального сховища/кешу)
    print("\n--- ЕТАП 2: Читання за відсутності мережі ---")
    print("Результат читання:", client.get_trial("TR-101"))

    # 5. Імітуємо відновлення зв'язку:
    print("\n--- ЕТАП 3: Мережа відновилася, запускаємо sync() ---")

    class MockOnlineRepository(TrialRepository):
        """Тестовий сервер для демонстрації успішної синхронізації."""
        def __init__(self):
            self.server_db: Dict[str, Dict[str, Any]] = {}

        def get_trial(self, trial_id: str) -> Optional[Dict[str, Any]]:
            return self.server_db.get(trial_id)

        def save_trial(self, trial_data: Dict[str, Any]) -> bool:
            self.server_db[trial_data["id"]] = trial_data
            logger.info(f"[SERVER] Картку {trial_data['id']} успішно прийнято сервером!")
            return True

    mock_server = MockOnlineRepository()
    offline_repo._wrapped = RetryDecorator(mock_server, max_retries=2, delay=0.5)

    offline_repo.sync()
    print(f"Залишилось у черзі після sync(): {len(offline_repo._queue)} шт.")
    print("Дані на сервері:", mock_server.server_db)

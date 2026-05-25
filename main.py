import asyncio
import aiohttp
from bs4 import BeautifulSoup
from urllib.parse import urljoin, urlparse
from collections import Counter
import re
import json
import logging
from typing import Set, List, Dict, Tuple, Optional

# Настройка логирования
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    datefmt='%H:%M:%S'
)
logger = logging.getLogger(__name__)


class NewsCrawler:
    def __init__(self, start_url: str, max_depth: int = 2, max_concurrent: int = 5):
        self.start_url = start_url
        self.base_domain = urlparse(start_url).netloc
        self.max_depth = max_depth
        self.max_concurrent = max_concurrent

        self.visited_urls: Set[str] = set()
        self.visited_lock = asyncio.Lock()          # для безопасного добавления ссылок
        self.task_queue = asyncio.Queue()
        self.analysis_results: Dict[str, Dict] = {}
        self.global_word_counter = Counter()
        self.http_session: Optional[aiohttp.ClientSession] = None

        # Стоп-слова (русские) – оставлены те же, что в оригинале
        self.stop_words = {
            'в', 'на', 'с', 'к', 'у', 'о', 'об', 'под', 'над', 'за', 'перед',
            'через', 'между', 'без', 'до', 'для', 'по', 'из', 'от', 'при',
            'про', 'вокруг', 'после', 'во', 'со', 'ко', 'обо',
            'и', 'а', 'но', 'да', 'или', 'либо', 'то', 'не', 'ни', 'что',
            'чтобы', 'потому', 'так', 'как', 'будто', 'словно', 'если',
            'хотя', 'однако', 'зато', 'также', 'тоже', 'причем', 'притом',
            'же', 'бы', 'ли', 'ведь', 'вон', 'вот', 'даже', 'уже', 'еще',
            'я', 'ты', 'он', 'она', 'оно', 'мы', 'вы', 'они',
            'мой', 'твой', 'его', 'ее', 'их', 'нас', 'вас', 'них',
            'этот', 'тот', 'такой', 'весь', 'это', 'все', 'всё', 'вся',
            'всех', 'всем', 'всеми', 'сам', 'сама', 'само', 'сами',
            'себя', 'себе', 'собой', 'быть', 'стать', 'эта', 'эти',
            'того', 'тому', 'тем', 'том', 'этом', 'этой', 'этих', 'этим', 'этими'
        }

    async def fetch_html(self, url: str) -> Optional[str]:
        """Асинхронная загрузка HTML с таймаутом и обработкой ошибок"""
        try:
            timeout = aiohttp.ClientTimeout(total=10)
            async with self.http_session.get(url, timeout=timeout) as response:
                if response.status == 200:
                    logger.info(f"✓ {url}")
                    return await response.text()
                else:
                    logger.warning(f"✗ {url} - статус {response.status}")
                    return None
        except asyncio.TimeoutError:
            logger.error(f"✗ Таймаут: {url}")
            return None
        except Exception as e:
            logger.error(f"✗ Ошибка {url}: {e}")
            return None

    def extract_text_and_links(self, html: str, current_url: str) -> Tuple[str, List[str]]:
        """Извлекает чистый текст и все внутренние ссылки (на том же домене)"""
        soup = BeautifulSoup(html, 'html.parser')
        # Удаляем шумные теги
        for tag in soup(['script', 'style', 'header', 'footer', 'nav', 'aside', 'menu']):
            tag.decompose()

        clean_text = soup.get_text(separator=' ', strip=True)

        links = set()
        for a in soup.find_all('a', href=True):
            href = a.get('href')
            if not href or href.startswith('#') or href.startswith('javascript:'):
                continue
            absolute = urljoin(current_url, href)
            parsed = urlparse(absolute)
            # Только тот же домен, http/https
            if parsed.netloc == self.base_domain and parsed.scheme in ('http', 'https'):
                # Сохраняем путь и параметры (query), но убираем якорь (#)
                clean_url = parsed._replace(fragment='').geturl()
                links.add(clean_url)

        return clean_text, list(links)

    def analyze_text(self, text: str, url: str) -> Dict:
        """Очистка текста, подсчёт слов, удаление стоп-слов, топ-10 для страницы"""
        text_lower = text.lower()
        # Регулярка: оставляем буквы (рус/англ), дефис внутри слова, пробелы
        # Удаляем всё остальное (цифры, знаки препинания, одиночные дефисы по краям)
        cleaned = re.sub(r'[^a-zа-яё\s-]', '', text_lower)
        # Разбиваем на слова
        words = cleaned.split()
        # Фильтрация: не стоп-слово, длина > 2
        meaningful = [w for w in words if w not in self.stop_words and len(w) > 2]

        if not meaningful:
            return {
                'url': url,
                'total_raw_words': len(words),
                'total_filtered_words': 0,
                'stop_words_removed': len(words),
                'unique_words_count': 0,
                'top_10_words': []
            }

        freq = Counter(meaningful)
        self.global_word_counter.update(meaningful)

        return {
            'url': url,
            'total_raw_words': len(words),
            'total_filtered_words': len(meaningful),
            'stop_words_removed': len(words) - len(meaningful),
            'unique_words_count': len(set(meaningful)),
            'top_10_words': freq.most_common(10)
        }

    async def process_page(self, url: str, depth: int):
        """Обрабатывает одну страницу: загрузка, извлечение текста/ссылок, анализ"""
        logger.info(f"[Глуб.{depth}] {url} (Очередь: {self.task_queue.qsize()})")
        html = await self.fetch_html(url)
        if not html:
            return

        text, links = self.extract_text_and_links(html, url)
        if text:
            analysis = self.analyze_text(text, url)
            self.analysis_results[url] = analysis
            logger.info(f"  Слов всего: {analysis['total_raw_words']}, "
                        f"после фильтрации: {analysis['total_filtered_words']}, "
                        f"удалено стоп-слов: {analysis['stop_words_removed']}")

        # Добавляем новые ссылки, если глубина позволяет
        if depth < self.max_depth:
            new_links = 0
            async with self.visited_lock:          # критическая секция
                for link in links:
                    if link not in self.visited_urls:
                        self.visited_urls.add(link)
                        await self.task_queue.put((link, depth + 1))
                        new_links += 1
            if new_links:
                logger.info(f"  +{new_links} новых ссылок")

        # Небольшая задержка, чтобы не перегружать сервер
        await asyncio.sleep(0.1)

    async def worker_task(self):
        """Воркер: забирает задачи из очереди и обрабатывает страницы"""
        while True:
            try:
                url, depth = await self.task_queue.get()
                try:
                    await self.process_page(url, depth)
                finally:
                    self.task_queue.task_done()   # гарантированно вызывается
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Непредвиденная ошибка в воркере: {e}")
                self.task_queue.task_done()       # тоже нужно, чтобы не заблокировать join

    async def run_crawler(self):
        """Запуск краулера: создание сессии, пул воркеров, старт обхода"""
        logger.info(f"Запуск краулера")
        logger.info(f"Стартовый URL: {self.start_url}")
        logger.info(f"Домен: {self.base_domain}, Глубина: {self.max_depth}")

        connector = aiohttp.TCPConnector(limit=self.max_concurrent)
        # Добавляем User-Agent для вежливости
        headers = {'User-Agent': 'Mozilla/5.0 (compatible; MyNewsCrawler/1.0)'}
        async with aiohttp.ClientSession(connector=connector, headers=headers) as self.http_session:
            async with self.visited_lock:
                self.visited_urls.add(self.start_url)
            await self.task_queue.put((self.start_url, 0))

            # Создаём воркеров
            workers = [asyncio.create_task(self.worker_task()) for _ in range(self.max_concurrent)]
            await self.task_queue.join()          # ждём, пока опустеет очередь

            for w in workers:
                w.cancel()
            await asyncio.gather(*workers, return_exceptions=True)

        logger.info("Обход завершён!")

    def save_results_to_file(self, filename: str = "crawler_results.json"):
        """Сохраняет результаты и глобальную статистику в JSON, затем выводит сводку"""
        global_top = self.global_word_counter.most_common(10)
        report = {
            "start_url": self.start_url,
            "domain": self.base_domain,
            "max_depth": self.max_depth,
            "total_pages_processed": len(self.analysis_results),
            "total_words_all_pages": sum(p['total_raw_words'] for p in self.analysis_results.values()),
            "total_filtered_words": sum(p['total_filtered_words'] for p in self.analysis_results.values()),
            "total_stop_words_removed": sum(p['stop_words_removed'] for p in self.analysis_results.values()),
            "total_unique_words_global": len(self.global_word_counter),
            "global_top_10_words": global_top,
            "pages_analysis": self.analysis_results
        }
        with open(filename, 'w', encoding='utf-8') as f:
            json.dump(report, f, indent=4, ensure_ascii=False)
        logger.info(f"Результаты сохранены в {filename}")
        self._print_summary(report)

    def _print_summary(self, report: Dict):
        """Вывод итогов в консоль"""
        print("\n\n" + "(✓)" * 15)
        print("РЕЗУЛЬТАТЫ РАБОТЫ ПОИСКОВОГО РОБОТА:")
        print(f"Обработано страниц: {report['total_pages_processed']}")
        print(f"Всего слов (включая стоп-слова): {report['total_words_all_pages']}")
        print(f"Удалено стоп-слов: {report['total_stop_words_removed']}")
        print(f"Слов после фильтрации: {report['total_filtered_words']}")
        print(f"Уникальных значимых слов: {report['total_unique_words_global']}")
        print("(!)" * 15)
        print("ТОП-10 САМЫХ ЧАСТЫХ ЗНАЧИМЫХ СЛОВ:")
        for i, (word, cnt) in enumerate(report['global_top_10_words'], 1):
            print(f"{i:2d}. {word:25s} - {cnt:5d} раз(а)")
        print("(!)" * 15 + "\n")


async def main():
    print("Задание: Сайт новостей - https://ura.news/ (топ 10 часто используемых слов)")
    start_url = input("\nВведите URL сайта (Enter для ura.news): ").strip()
    if not start_url:
        start_url = "https://ura.news"
        print(f"Использован URL: {start_url}")

    try:
        depth_input = input("Глубина обхода (0-2, Enter для 1): ").strip()
        depth = int(depth_input) if depth_input else 1
        depth = max(0, min(depth, 2))
    except ValueError:
        depth = 1

    print(f"\nНачинаем обход сайта... (глубина={depth})")
    crawler = NewsCrawler(start_url, max_depth=depth, max_concurrent=3)
    await crawler.run_crawler()
    crawler.save_results_to_file()


if __name__ == "__main__":
    asyncio.run(main())
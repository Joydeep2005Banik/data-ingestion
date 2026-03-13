#just using human rights for now

from datetime import datetime, timezone
from xml.etree import ElementTree as ET

import requests


UN_NEWS_RSS_URL = "https://news.un.org/feed/subscribe/en/news/topic/human-rights/feed/rss.xml"


def collect(max_records: int = 5) -> list[dict]:
    response = requests.get(UN_NEWS_RSS_URL, timeout=20)
    response.raise_for_status()

    root = ET.fromstring(response.content)
    items = root.findall("./channel/item")
    records: list[dict] = []

    for item in items[:max_records]:
        title = item.findtext("title")
        link = item.findtext("link")
        pub_date = item.findtext("pubDate")
        description = item.findtext("description")
        records.append(
            {
                "source": "un_news_rss",
                "domain": "society",
                "source_type": "scraper_rss",
                "external_id": link,
                "observed_at": datetime.now(timezone.utc).isoformat(),
                "payload": {
                    "title": title,
                    "link": link,
                    "pub_date": pub_date,
                    "description": description,
                },
            }
        )

    return records
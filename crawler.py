import asyncio

from crawl4ai import (
    AsyncWebCrawler,
    BrowserConfig,
    CrawlerRunConfig,
    CacheMode,
)
from crawl4ai.markdown_generation_strategy import DefaultMarkdownGenerator
from crawl4ai.content_filter_strategy import PruningContentFilterLXML


async def crawl(url):
    try:
        browser_config = BrowserConfig(
            headless=True
        )

        markdown_generator = DefaultMarkdownGenerator(
            content_filter=PruningContentFilterLXML(
                threshold=0.4,
                threshold_type="fixed"
            )
        )

        run_config = CrawlerRunConfig(
            cache_mode=CacheMode.BYPASS,
            markdown_generator=markdown_generator
        )

        print("Starting crawler...")
        print("URL:", url)

        async with AsyncWebCrawler(config=browser_config) as crawler:

            result = await crawler.arun(
                url=url,
                config=run_config
            )

        if result.success:
            return {
                "title": result.metadata.get("title", ""),
                "raw_markdown": result.markdown.raw_markdown,
                "fit_markdown": result.markdown.fit_markdown,
                "html": result.html,
                "cleaned_html": result.cleaned_html
            }

        return None

    except Exception as e:
        print("Crawler Exception:", repr(e))
        return None


async def main():
    url = input("Enter URL: ")
    data = await crawl(url)

    if data:
        print("Success")
    else:
        print("Failed")


if __name__ == "__main__":
    asyncio.run(main())
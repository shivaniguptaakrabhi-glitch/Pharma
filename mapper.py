import asyncio
from collections import Counter
from crawl4ai import DomainMapperConfig, DomainMapper

async def main():
    async with DomainMapper() as mapper:
        results = await mapper.scan(
            "1mg.com",                      
            config=DomainMapperConfig(
                source="sitemap+cc+wayback+robots+feed+homepage",
                max_urls=-1,            
                concurrency=10,             
                extract_head=False, 
                source_timeout=1800        
            ),
        )

    print(f"Found {len(results)} URLs")
    print(Counter(r["source"] for r in results))   

    with open("1mg_urls.txt", "w", encoding="utf-8") as f:
        for r in results:
            f.write(r["url"] + "\n")

asyncio.run(main())

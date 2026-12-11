import asyncio
from collections import Counter
from crawl4ai import DomainMapperConfig, DomainMapper
from urllib.parse import urlparse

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

    drug_count = 0

    with open("drug_urls.txt", "w", encoding="utf-8") as f:
        for r in results:
            url = r["url"]
            path = urlparse(url).path
            # Keep only drug pages
            if path.startswith("/drugs/" ):
                f.write(url + "\n")
                drug_count += 1

    print(f"Drug URLs saved: {drug_count}")

asyncio.run(main())
import asyncio
import hashedtokens as ht

async def main():
    result = await ht.request(
        "https://httpbin.org/get",
        {"source": "wrapper-live-test"},
        "GET",
        timeout=60,
        collection="python-wrapper-live-test",
    )

    print("External API status:", result.response_obj.status_code)
    print("External API body:", result.response_obj.json)
    print("EDMS result:", result.ht_response)

asyncio.run(main())
import asyncio

from taskprobe import WorkerScenario


async def send_email(payload: dict[str, str]) -> str:
    return f"sent:{payload['recipient']}"


async def main() -> None:
    scenario = WorkerScenario(send_email)
    scenario.enqueue({"recipient": "dev@example.com"})
    result = await scenario.run()

    print(result.to_json())


if __name__ == "__main__":
    asyncio.run(main())

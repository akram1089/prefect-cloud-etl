from prefect import flow, task


@task
def say_hello(name: str) -> str:
    """A tiny Prefect task that returns a greeting string."""
    greeting = f"Hello, {name}! (from Prefect)"
    print(greeting)
    return greeting


@flow(name="hello-world")
def hello_flow(name: str = "Prefect Cloud") -> str:
    """Simple hello-world Prefect flow.

    Run locally with `python flows/hello_flow.py` or deploy to Prefect Cloud.
    """
    return say_hello(name)


if __name__ == "__main__":
    # Quick local run
    hello_flow("World")

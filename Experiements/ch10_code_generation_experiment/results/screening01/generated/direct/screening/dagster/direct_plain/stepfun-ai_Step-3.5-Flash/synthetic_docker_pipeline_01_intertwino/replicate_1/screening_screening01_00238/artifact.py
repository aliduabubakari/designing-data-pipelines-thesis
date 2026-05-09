def run_container(image, environment, volumes, command=None):
    client = docker.from_env()
    container = client.containers.run(
        image=image,
        command=command,
        environment=environment,
        volumes=volumes,
        remove=True,  # remove container after exit
        detach=False,  # run in foreground
    )
    # The container output is in container.logs() but we might want to capture it?
    # We'll just wait for it to finish and check the exit code.
    # The `remove=True` will remove the container after it exits.
    # We can get the exit code by container.attrs['State']['ExitCode'] but since we are not detaching, we can get it from the return?
    # Actually, `containers.run` returns the logs if `detach=False`. We don't need the logs, but we want to raise if the container fails.
    # The `containers.run` will raise an exception if the container exits with non-zero? By default, it does not. We can check the exit code by getting the container after it runs? But we set remove=True, so the container is removed. We can set `remove=False` and then inspect? But we want to clean up.

    # Alternatively, we can use:
    #   container = client.containers.run(..., detach=True)
    #   result = container.wait()
    #   exit_code = result['StatusCode']
    #   logs = container.logs()
    #   container.remove()
    #   if exit_code != 0:
    #       raise Exception(f"Container {image} failed with exit code {exit_code}")
    # But we are using `remove=True` and `detach=False` which runs and then removes and returns logs. It does not raise on non-zero exit.

    # We'll change to detach=True and then wait and check.

    # However, note that the step might produce output files. We don't want to fail if the container fails? We do.

    # Let's do:

    container = client.containers.run(
        image=image,
        command=command,
        environment=environment,
        volumes=volumes,
        detach=True,
    )
    exit_code = container.wait()['StatusCode']
    logs = container.logs().decode('utf-8')
    container.remove()
    if exit_code != 0:
        raise Exception(f"Container {image} failed with exit code {exit_code}:\n{logs}")
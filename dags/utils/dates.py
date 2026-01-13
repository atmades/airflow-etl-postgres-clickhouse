def get_ds(context) -> str:
    dag_run = context.get("dag_run")
    if dag_run and dag_run.conf and dag_run.conf.get("ds"):
        return dag_run.conf["ds"]
    return context["ds"]
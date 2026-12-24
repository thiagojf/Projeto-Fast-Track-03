# Upgrade Databricks SDK to the latest version and restart Python to see updated packages
%pip install --upgrade databricks-sdk==0.70.0
%restart_python

from databricks.sdk.service.jobs import JobSettings as Job


Job_Projeto_Fast_Track_T3 = Job.from_dict(
    {
        "name": "Job Projeto-Fast-Track-T3",
        "tasks": [
            {
                "task_key": "Carga_Pouso",
                "notebook_task": {
                    "notebook_path": "/Workspace/Users/thiagofaria87@escoladotrabalhador40.com.br/Projeto-Fast-Track-03/dados_climaticos/raw_pouso/nb_ORQUESTRADOR_PADRAO_pouso",
                    "source": "WORKSPACE",
                },
            },
            {
                "task_key": "Carga_Bruto",
                "depends_on": [
                    {
                        "task_key": "Carga_Pouso",
                    },
                ],
                "notebook_task": {
                    "notebook_path": "/Workspace/Users/thiagofaria87@escoladotrabalhador40.com.br/Projeto-Fast-Track-03/dados_climaticos/bruto/nb_ORQUESTRADOR_PADRAO_bruto",
                    "source": "WORKSPACE",
                },
            },
            {
                "task_key": "Carga_Curado",
                "depends_on": [
                    {
                        "task_key": "Carga_Bruto",
                    },
                ],
                "notebook_task": {
                    "notebook_path": "/Workspace/Users/thiagofaria87@escoladotrabalhador40.com.br/Projeto-Fast-Track-03/dados_climaticos/curado/nb_ORQUESTRADOR_PADRAO_curado",
                    "source": "WORKSPACE",
                },
            },
            {
                "task_key": "Carga_Consumo",
                "depends_on": [
                    {
                        "task_key": "Carga_Curado",
                    },
                ],
                "notebook_task": {
                    "notebook_path": "/Workspace/Users/thiagofaria87@escoladotrabalhador40.com.br/Projeto-Fast-Track-03/dados_climaticos/consumo/nb_ORQUESTRADOR_PADRAO_consumo",
                    "source": "WORKSPACE",
                },
            },
            {
                "task_key": "Governanca_OPTIMIZE_e_ZORDER_BY",
                "depends_on": [
                    {
                        "task_key": "Carga_Consumo",
                    },
                ],
                "notebook_task": {
                    "notebook_path": "/Workspace/Users/thiagofaria87@escoladotrabalhador40.com.br/Projeto-Fast-Track-03/dados_climaticos/governanca/nb_governanca_optimize_zorder",
                    "source": "WORKSPACE",
                },
            },
        ],
        "queue": {
            "enabled": True,
        },
        "performance_target": "PERFORMANCE_OPTIMIZED",
        "parent_path": "/Workspace/Users/thiagofaria87@escoladotrabalhador40.com.br",
        "triggers": [
            {
                "pause_status": "UNPAUSED",
                "schedule": {
                    "quartz_cron_expression": "5 30 12 * * ?",
                    "timezone_id": "America/Sao_Paulo",
                },
            },
        ],
    }
)

from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
w.jobs.reset(new_settings=Job_Projeto_Fast_Track_T3, job_id=377208213496371)
# or create a new job using: w.jobs.create(**Job_Projeto_Fast_Track_T3.as_shallow_dict())

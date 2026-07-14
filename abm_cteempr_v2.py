# %%
# Importar clases e inicializar variables
import awswrangler as wr
from datetime import date
from dateutil.relativedelta import relativedelta

# Cantidad de meses anteriores considerados para determinar la historia de dispersión
nu_meses_hist = 6
print(f"nu_meses_hist = {nu_meses_hist}")

# Cálculo de fechas usando python
fh_mes = date.today().replace(day=1) - relativedelta(months=1)
print(f"fh_mes = {fh_mes}")

from athena_utils import AthenaHelper
ath = AthenaHelper(
    database="sbx_catalog",
    tmp_database="tmp",
    workgroup="sandbox",
)

# %%
# Crear la base de dispersiones del corte actual
sql = """
select
     fh_corte fh_corte_base
    ,nu_cte_empresa
    ,detalle_banca
    ,cd_oficina_empresa
    ,nu_empresa
    ,ar_empresa
    ,at_empresa
    ,mn_empresa
    ,bt_empresa
    ,br_empresa
    ,baja
    ,bajapot
    ,stkmant
    ,stkreing
    ,alta
    ,m1
    ,m2
    ,m3
    ,de0ka2k
    ,de2ka3k
    ,de3ka8k
    ,de8komas
    ,nominas
FROM sbx_catalog.tu_dcc_repo_cteempr
where fh_corte = date_trunc('month', :fh_mes)
and stkmant + stkreing + alta > 0
"""

resp = ath.replace_tmp_table_as(
    sql=sql,
    ctas_table="datanom_base_corte",
    params={"fh_mes": fh_mes},
)
print(resp)

# %%
# Crear el histórico de dispersiones pasadas
sql = """
select
     fh_corte fh_ult_mes_disp
    ,nu_cte_empresa
    ,detalle_banca
    ,cd_oficina_empresa
    ,nu_empresa
    ,ar_empresa
    ,at_empresa
    ,mn_empresa
    ,bt_empresa
    ,br_empresa
    ,baja
    ,bajapot
    ,stkmant
    ,stkreing
    ,alta
    ,m1
    ,m2
    ,m3
    ,de0ka2k
    ,de2ka3k
    ,de3ka8k
    ,de8komas
    ,nominas
from
(
    select
         x.*
        ,row_number() over(partition by nu_cte_empresa order by fh_corte desc) as rn
    from sbx_catalog.tu_dcc_repo_cteempr x
    where fh_corte between date_add('month', -:nu_meses_hist, date_trunc('month', :fh_mes))
                       and date_add('month', -1, date_trunc('month', :fh_mes))
      and stkmant + stkreing + alta > 0
) y
where rn = 1
"""

resp = ath.replace_tmp_table_as(
    sql=sql,
    ctas_table="datanom_hist_corte",
    params={"nu_meses_hist": nu_meses_hist, "fh_mes": fh_mes},
)
print(resp)

# %%
# Actualizar tu_dcc_abm_cteempr con el comparativo
sql = """
select
     coalesce(a.nu_cte_empresa, b.nu_cte_empresa) nu_cte_empresa
    --,coalesce(a.detalle_banca		,b.detalle_banca	  ) detalle_banca # Falla cuando cte empresa existe y detalle banca base es nulo
    ,case when a.nu_cte_empresa is not null then a.detalle_banca	
          else b.detalle_banca end detalle_banca
    ,coalesce(a.cd_oficina_empresa, b.cd_oficina_empresa) cd_oficina_empresa
    ,coalesce(a.nu_empresa, b.nu_empresa) nu_empresa
    ,case when b.nu_cte_empresa is null then 'A' -- Alta
          when a.nu_cte_empresa is null then 'B' -- Baja
          else 'M' end status                    -- Mantiene
    ,a.fh_corte_base
    ,b.fh_ult_mes_disp
    ,date_diff(
        'month',
        coalesce(b.fh_ult_mes_disp, date_trunc('month', :fh_mes)),
        coalesce(a.fh_corte_base, date_trunc('month', :fh_mes))
     ) * (case when a.nu_cte_empresa is null then -1 else 1 end) dif_disp_men -- negativo si es una baja
    ,coalesce(a.ar_empresa, b.ar_empresa) ar_empresa
    ,coalesce(a.at_empresa, b.at_empresa) at_empresa
    ,coalesce(a.mn_empresa, b.mn_empresa) mn_empresa
    ,coalesce(a.bt_empresa, b.bt_empresa) bt_empresa
    ,coalesce(a.br_empresa, b.br_empresa) br_empresa
    ,coalesce(a.baja, b.baja) baja
    ,coalesce(a.bajapot, b.bajapot) bajapot
    ,coalesce(a.stkmant, b.stkmant) stkmant
    ,coalesce(a.stkreing, b.stkreing) stkreing
    ,coalesce(a.alta, b.alta) alta
    ,coalesce(a.m1, b.m1) m1
    ,coalesce(a.m2, b.m2) m2
    ,coalesce(a.m3, b.m3) m3
    ,coalesce(a.de0ka2k, b.de0ka2k) de0ka2k
    ,coalesce(a.de2ka3k, b.de2ka3k) de2ka3k
    ,coalesce(a.de3ka8k, b.de3ka8k) de3ka8k
    ,coalesce(a.de8komas, b.de8komas) de8komas
    ,coalesce(a.nominas, b.nominas) nominas
    ,date_trunc('month', :fh_mes) fh_corte
from tmp.datanom_base_corte a
full outer join tmp.datanom_hist_corte b
    on a.nu_cte_empresa = b.nu_cte_empresa
"""

resp = ath.overwrite_table_partition(
    insert_sql=sql,
    insert_table="tu_dcc_abm_cteempr",
    target_partition=f"fh_corte={fh_mes}",
    params={"fh_mes": fh_mes},
)
print(resp)

{{ config(materialized='view') }}

-- Une ligne par cohorte demarree depuis juin 2025 : la part de RCS dans les
-- messages que ses familles ont recus, face a ses appels. Sert la carte
-- « Cohorte après cohorte » du dashboard « Le RCS dans le programme » : a
-- mesure que le RCS prend de la place, les appels bougent-ils ?
--
-- CE N'EST PAS UNE MESURE D'EFFET. Le RCS est arrive pour tout le monde en
-- meme temps (17 mars 2026) : les cohortes d'avant et d'apres different aussi
-- par la saison, les accompagnantes, la prise de rendez-vous (mai 2026). La
-- vue montre si quelque chose a bouge, pas pourquoi.
--
-- LES NUMERATEURS SONT EXPOSES BRUTS, sans taux : deux cohortes peuvent
-- partager un mois, voire un jour de demarrage, et Metabase additionne les
-- series d'une meme abscisse. Tout taux se calcule en ratio de sommes.
--
-- Messages : ceux de analytics.messages_rcs_sms rattaches a la cohorte (voir
-- la regle dans fact.messages_envoyes). Les cohortes de 2025 ont une part de
-- RCS non nulle parce que leur programme courait encore en mars 2026.
-- Appels : sessions terminees a statut renseigne, une ligne par famille x
-- session (analytics.rcs_familles_sessions).
-- Double KO : familles en KO aux sessions 0 ET 1, parmi celles dont les deux
-- statuts sont renseignes -- c'est lui qui declenche le desengagement
-- automatique, donc l'attrition d'une cohorte.

with sessions as (
    select * from {{ ref('rcs_familles_sessions') }}
),

appels as (
    select
        cohorte,
        max(date_debut_cohorte)             as date_debut_cohorte,
        count(distinct family_id)           as nb_familles,
        count(*)                            as nb_sessions,
        count_if(is_appel_ok)               as nb_appels_ok
    from sessions
    group by 1
),

sessions_0_et_1 as (
    select
        cohorte,
        family_id,
        count_if(statut_appel = 'KO')       as nb_ko
    from sessions
    where session in (0, 1)
    group by 1, 2
    having count(*) = 2
),

double_ko as (
    select
        cohorte,
        count(*)                            as nb_familles_sessions_0_et_1,
        count_if(nb_ko = 2)                 as nb_familles_double_ko
    from sessions_0_et_1
    group by 1
),

messages as (
    select
        cohorte,
        count(*)                            as nb_messages,
        count_if(is_rcs)                    as nb_rcs
    from {{ ref('messages_rcs_sms') }}
    where cohorte is not null
    group by 1
)

select
    appels.cohorte,
    appels.date_debut_cohorte,
    date_trunc('month', appels.date_debut_cohorte)::date    as mois_debut_cohorte,
    appels.nb_familles,
    coalesce(messages.nb_messages, 0)                       as nb_messages,
    coalesce(messages.nb_rcs, 0)                            as nb_rcs,
    appels.nb_sessions,
    appels.nb_appels_ok,
    coalesce(double_ko.nb_familles_sessions_0_et_1, 0)      as nb_familles_sessions_0_et_1,
    coalesce(double_ko.nb_familles_double_ko, 0)            as nb_familles_double_ko
from appels
left join double_ko
    on double_ko.cohorte = appels.cohorte
left join messages
    on messages.cohorte = appels.cohorte
where appels.date_debut_cohorte >= '2025-06-01'

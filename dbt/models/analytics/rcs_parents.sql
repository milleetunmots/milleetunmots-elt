{{ config(materialized='table') }}

-- Une ligne par parent ayant recu au moins 10 RCS depuis le 13 juillet 2026 :
-- ce que son telephone fait d'un RCS, deduit des accuses revenus pour
-- l'ensemble de ses messages. Sert la carte « Téléphones des parents » du
-- dashboard « Le RCS dans le programme ».
--
-- POURQUOI PAR PARENT. Message par message, pres d'un RCS sur deux est « Sans
-- accusé », parce que l'accuse de livraison se perd dans les gros envois
-- (fact.messages_envoyes, limite 2). Mais un seul accuse suffit a savoir ce
-- que fait un telephone, et sur dix messages au moins il en revient presque
-- toujours un : 2 % seulement des parents restent indetermines.
--
-- telephone :
--   RCS, lecture visible      au moins un RCS « Ouvert » : le telephone recoit
--                             le RCS et renvoie l'accuse de lecture.
--   RCS, lecture non visible  jamais « Ouvert », au moins un « Reçu » en RCS :
--                             le telephone recoit le RCS, mais l'accuse de
--                             lecture est coupe -- ou le parent n'ouvre rien,
--                             les deux ne se distinguent pas.
--   Pas de RCS, reçoit en SMS jamais recu en RCS, au moins un repli SMS vu.
--   Indéterminé               que des « Sans accusé » et des echecs.
--
-- CE QUE CA PERMET DE DIRE. La vraie part de RCS qui arrivent en SMS est celle
-- des messages envoyes aux telephones sans RCS (environ 17 %), pas la part de
-- « Remis en SMS » (5 %). Et la part de RCS ouverts se lit chez les parents
-- dont la lecture est visible : elle y est de 68 %, mais ces parents sont, par
-- construction, ceux qui ont ouvert au moins un message. Rapportee a tous les
-- telephones RCS, elle descend a 46 % si l'on suppose que les autres n'ouvrent
-- jamais rien : la verite est entre les deux, le plancher d'ensemble (38 %)
-- en dessous.
--
-- Le profil est calcule sur toute la periode : un parent qui change de
-- telephone garde le plus favorable des deux.

with rcs as (
    select *
    from {{ ref('messages_rcs_sms') }}
    where is_accuses_exploitables
),

par_parent as (
    select
        parent_id,
        count(*)                                as nb_rcs,
        count_if(issue = 'Ouvert')              as nb_ouverts,
        count_if(issue = 'Reçu')                as nb_recus,
        count_if(issue = 'Remis en SMS')        as nb_remis_sms,
        count_if(is_repli_sms)                  as nb_replis_vus,
        count_if(issue = 'Sans accusé')         as nb_sans_accuse,
        count_if(issue = 'Non reçu')            as nb_non_recus
    from rcs
    group by 1
    having count(*) >= 10
)

select
    parent_id,
    case
        when nb_ouverts > 0 then 'RCS, lecture visible'
        when nb_recus > 0 then 'RCS, lecture non visible'
        when nb_replis_vus > 0 then 'Pas de RCS, reçoit en SMS'
        else 'Indéterminé'
    end                                         as telephone,
    case
        when nb_ouverts > 0 then 1
        when nb_recus > 0 then 2
        when nb_replis_vus > 0 then 3
        else 4
    end                                         as telephone_rang,
    nb_rcs,
    nb_ouverts,
    nb_recus,
    nb_remis_sms,
    nb_sans_accuse,
    nb_non_recus
from par_parent

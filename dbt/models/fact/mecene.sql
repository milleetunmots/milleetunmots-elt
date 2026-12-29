with admin_users as (
    select *
    from {{ ref('stg_1001mots_app__admin_users') }}
),

child_supports as (
    select *
    from {{ ref('stg_1001mots_app__child_supports') }}
),

family_enrollment as (
    select *
    from {{ ref('family_enrollment') }}
),

-- Raisons d'inscription remises à plat en une colonne lisible.
-- Même forme que child_tag_list : pratique pour lire une ligne, inutilisable
-- pour compter. Pour compter par raison, passer par family_enrollment_reasons.
enrollment_reasons_agg as (
    select
        family_id,
        listagg(reason_label, ', ') within group (order by reason_label) as enrollment_reasons_list
    from {{ ref('family_enrollment_reasons') }}
    group by family_id
),

-- Langues regroupées, remises à plat. Même usage que enrollment_reasons_list :
-- lisible sur une ligne, pas fait pour compter. Pour compter par langue, passer
-- par family_languages.
languages_agg as (
    select
        family_id,
        listagg(distinct language_label, ', ') within group (order by language_label) as languages_list,
        -- Langues autres que le français : base de nb_languages_at_home.
        count(distinct iff(is_french, null, language_label)) as nb_other_languages
    from {{ ref('family_languages') }}
    where is_language
    group by family_id
),

children_sources as (
    select *
    from {{ ref('stg_1001mots_app__children_sources') }}
),

children as (
    select *
    from {{ ref('child') }}
),

parents as (
    select *
    from {{ ref('parent') }}
),

groups as (
    select *
    from {{ ref('groups') }}
),

sources as (
    select *
    from {{ ref('stg_1001mots_app__sources') }}
),

versions as (
    select *
    from {{ ref('stg_1001mots_app__versions') }}
),

child_parent_family as (
    select *
    from {{ ref('family') }}
    where date_discarded is null
),

source as (
    select 
        css.child_id,
        css.source_id,
        css.is_reenrollment,
        s.name,
        s.channel,
        s.department
    from children_sources css
    inner join sources s
        on css.source_id = s.source_id
),

-- CTEs pour les tags utilisant les tables staging
tags AS (
    SELECT * FROM {{ ref('stg_1001mots_app__tags') }}
),

taggings AS (
    SELECT * FROM {{ ref('stg_1001mots_app__taggings') }}
),

child_tags AS (
    SELECT
        tg.taggable_id AS child_id,
        LISTAGG(t.tag_name, ',') WITHIN GROUP (ORDER BY t.tag_name) AS child_tag_list
    FROM taggings AS tg
    INNER JOIN tags AS t
        ON tg.tag_id = t.tag_id
    WHERE tg.taggable_type = 'Child'
    GROUP BY tg.taggable_id
),

child_support_tags AS (
    SELECT
        tg.taggable_id AS family_id,
        LISTAGG(t.tag_name, ',') WITHIN GROUP (ORDER BY t.tag_name) AS child_support_tag_list
    FROM taggings AS tg
    INNER JOIN tags AS t
        ON tg.tag_id = t.tag_id
    WHERE tg.taggable_type = 'ChildSupport'
    GROUP BY tg.taggable_id
),

-- CTE pour récupérer les tags par famille (taggable_type = 'Family')
tags_a AS (
    SELECT 
        t.tag_id,
        t.tag_name,
        tg.taggable_id AS child_id,
        tg.date_created
    FROM taggings AS tg
    INNER JOIN tags AS t
        ON tg.tag_id = t.tag_id
    WHERE tg.taggable_type = 'Child' AND tg.tag_id IN ('1085')
),

change_status as (
    select 
        item_id,
        --parse_json(object_changes):"group_status"[1] as group_status,
        max(parse_json(object_changes):"updated_at"[0]) as date_updated
        --parse_json(object_changes):"updated_at"[0] as date_updated
    from children c 
    left join versions v
        on v.item_id = c.child_id
    -- Voir avec Marion
    -- Que faire des cas ou il y a plusieurs changement de group_status ?
    -- On utilise group_status = waiting dans les macros mais ne fait pas partie des cas détectés
    where item_type = 'Child' 
        and parse_json(object_changes):"group_status"[1] in ('stopped', 'disengaged')
    group by 1--,2
),

child_data as (
    select 
        c.child_id, 
        c.gender,
        c.date_created,
        g.group_name,
        g.is_excluded_from_analytics,
        g.date_started, 
        g.date_ended_clean as ended_at_clean,
        p.departement,
        c.date_birth as birthdate,
        c.age_at_registration,
        c.child_age_in_month,
        c.group_status as child_status
    from children c
    left join parents p 
        on c.parent1_id = p.parent_id
    left join groups g 
        on c.group_id = g.group_id
),

child_lead as (
    select 
        cd.child_id,
        cd.gender,
        cd.group_name, 
        date(cd.date_created) as date_created,
        date(cd.date_started) as date_started, 
        date(cd.ended_at_clean) as ended_at_clean,
        date(cs.date_updated) as date_updated,
        --cs.group_status,
        case 
            when date(ended_at_clean) <= date(date_updated) then date(ended_at_clean)
            when date(date_updated) <= date(ended_at_clean) then date(date_updated)
            else date(ended_at_clean) 
        end as ended_at_perso,
        cd.departement,
        cd.age_at_registration,
        cd.child_age_in_month,
        cd.child_status--,
        --cd.is_excluded_from_analytics
        --null as child_status
    from child_data cd 
    left join change_status cs
        on cd.child_id = cs.item_id
    left join tags_a as ta
        on cd.child_id = ta.child_id
    where is_excluded_from_analytics = false 
        or (is_excluded_from_analytics is null and ta.tag_id is null)
    --where (is_excluded_from_analytics = false 
    --    or (is_excluded_from_analytics is null and child_status != 'not_supported'))
)

select
    concat(cpf.family_id, '_', cpf.child_id) as ind,
    --is_excluded_from_analytics,
    cpf.family_id,
    cl.group_name as cohort_name,
    -- filters
    s.is_reenrollment,
    s.channel as source_channel,
    s.name as source_name,
    LPAD(TRIM(s.department), 2, '0') as source_department,
    p.postal_code as family_postal_code,
    p.city_name as family_city,
    date_trunc('year', cpf.date_created) as year_of_registration,
    p.departement,
    concat(COALESCE(p.departement, ''), '_', COALESCE(LPAD(TRIM(s.department), 2, '0'), '')) as source_or_family_department,

    -- main fields
    cl.child_id,
    ct.child_tag_list,
    cst.child_support_tag_list,
    cl.date_started as date_cohort_started,
    cl.gender,
    cpf.is_a_father,
    iff(p.gender ='m', 1, 0) + iff(p2.gender ='m', 1, 0) as nb_father,
    iff(p.gender ='f', 1, 0) + iff(p2.gender ='f', 1, 0) as nb_mother,
    date_trunc('month', cpf.date_created) as month_of_registration,
    cpf.date_created as date_of_registration,
    cl.child_status,
    cl.child_status != 'not_supported' as is_accompanied,
    CASE
        WHEN source_channel = 'pmi' THEN concat('CD ', p.departement)
        ELSE source_name
    END as source_compta_analytique,

    -- age category
    child_age_in_month,

    -- formulaire d'inscription
    -- Attention au grain : mecene est à la maille enfant, ces colonnes sont à la
    -- maille famille. Une fratrie de deux enfants porte deux fois les mêmes
    -- raisons. Compter en count(distinct family_id), jamais en count(*).
    fe.has_enrollment_reasons,
    fe.nb_enrollment_reasons,
    era.enrollment_reasons_list,
    -- Les raisons ne sont collectées que depuis le 2026-03-27 : filtrer là-dessus
    -- pour tout taux de remplissage, sinon le dénominateur est faussé.
    fe.is_after_enrollment_form_launch,
    -- is_bilingual existe depuis 2022, mais est renseigné soit à l'inscription,
    -- soit plus tard par l'accompagnante au call 0. is_multilingual est null
    -- tant que personne n'a répondu : filtrer sur is_multilingual_known.
    fe.is_multilingual,
    fe.is_multilingual_known,
    la.languages_list,
    -- Nombre de langues parlées à la maison, à la maille famille (compter en
    -- count(distinct family_id)). Le champ source est la langue parlée EN PLUS
    -- du français : le français n'y est écrit que dans 37 % des réponses. Il est
    -- donc compté d'office pour toute famille plurilingue, écrit ou non.
    -- Hypothèses : une famille « non plurilingue » parle une langue, sans dire
    -- laquelle ; une famille plurilingue qui ne nomme aucune langue reconnue a
    -- nb_languages_at_home à null et sa propre tranche ; null partout tant que
    -- la question n'a pas de réponse (is_multilingual_known faux).
    case
        when fe.is_multilingual = false then 1
        when fe.is_multilingual and coalesce(la.nb_other_languages, 0) > 0
            then la.nb_other_languages + 1
    end as nb_languages_at_home,
    -- Quatre tranches, lisibles en camembert : « 4 langues ou plus » (1 à 2 %)
    -- est regroupé avec 3, et le libellé de l'inconnu tient dans une légende.
    -- Le détail reste dans nb_languages_at_home.
    case
        when fe.is_multilingual = false then '1 langue'
        when fe.is_multilingual and coalesce(la.nb_other_languages, 0) = 0 then 'Langues non précisées'
        when la.nb_other_languages = 1 then '2 langues'
        when la.nb_other_languages >= 2 then '3 langues ou plus'
    end as languages_at_home_bucket,

    -- accompagnement indicators
    
    -- accompagnement indicators N-2
    {{ accompagnement_annee_n_moins_2('cl.date_started', 'cl.ended_at_perso', 'cl.date_created', 'cl.child_status') }} as accompagnement_annee_n_moins_2,
    
    -- accompagnement indicators N-1
    {{ accompagnement_annee_n_moins_1('cl.date_started', 'cl.ended_at_perso', 'cl.date_created', 'cl.child_status') }} as accompagnement_annee_n_moins_1,
    {{ accompagnement_annee_n_moins_1_decompose('cl.date_started', 'cl.ended_at_perso', 'cl.date_created', 'cl.child_status') }} as accompagnement_annee_n_moins_1_decompose,
    
    -- accompagnement indicators N
    {{ accompagnement_annee_n('cl.date_started', 'cl.ended_at_perso', 'cl.date_created', 'cl.child_status') }} as accompagnement_annee_n,
    {{ accompagnement_annee_n_decompose('cl.date_started', 'cl.ended_at_perso', 'cl.date_created', 'cl.child_status') }} as accompagnement_annee_n_decompose,

    -- accompagnement indicators N+1
    {{ accompagnement_annee_n_1('cl.date_started', 'cl.ended_at_perso', 'cl.date_created') }} as accompagnement_annee_n_1,
    {{ accompagnement_annee_n_1_ajuste('cl.date_started', 'cl.ended_at_perso') }} as accompagnement_annee_n_1_ajuste,
    {{ accompagnement_annee_n_1_ajuste_decompose('cl.date_started', 'cl.ended_at_perso') }} as accompagnement_annee_n_1_ajuste_decompose,

from child_lead cl 
left join source s 
    on cl.child_id = s.child_id 
left join child_parent_family cpf 
    on cpf.child_id = cl.child_id
left join parents p 
    on p.parent_id = cpf.parent1_id
left join parents p2 
    on p2.parent_id = cpf.parent2_id
left join child_tags ct
    on ct.child_id = cl.child_id
left join child_support_tags cst
    on cst.family_id = cpf.family_id
left join family_enrollment fe
    on fe.family_id = cpf.family_id
left join enrollment_reasons_agg era
    on era.family_id = cpf.family_id
left join languages_agg la
    on la.family_id = cpf.family_id

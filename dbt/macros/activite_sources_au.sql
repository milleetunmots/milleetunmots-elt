{% macro activite_sources_au(date_reference) %}
-- Le statut de chaque source a UNE date de reference. fact.activite_sources
-- l'appelle avec current_date ; analytics.sources_sorties avec la date du run
-- precedent, pour retrouver le statut qu'avait chaque source avant ses
-- dernieres inscriptions. Simple enveloppe : le calcul est dans
-- activite_sources_aux_dates.
{{ activite_sources_aux_dates('select (' ~ date_reference ~ ')::date as date_reference') }}
{% endmacro %}


{% macro activite_sources_aux_dates(requete_dates) %}
-- Corps de fact.activite_sources, calcule a chacune des dates de reference que
-- rend requete_dates (une requete qui renvoie une colonne date_reference, une
-- ou plusieurs lignes) : une ligne par source et par date. A chaque date, les
-- inscriptions posterieures sont ignorees et chaque fenetre (90, 180, 365
-- jours, silence en cours) se compte depuis cette date.
--
-- Il n'y a pas d'historique des statuts : c'est ce recalcul qui en tient lieu
-- (analytics.sources_sorties, analytics.statuts_sources_jour). Les regles
-- vivent ici, une seule fois. Limite : l'archivage et le rattachement
-- financeur sont ceux du jour, pas ceux de la date de reference.
--
-- Passee d'une date a plusieurs le 2026-12-29 pour comparer les statuts entre
-- deux dates (dashboard 122). Verifie neutre : a la date du dernier calcul,
-- elle rend fact.activite_sources a l'identique.
with reference as (
    {{ requete_dates }}
),

source_project as (
    select * from {{ ref('source_project') }}
),

sources as (
    select * from {{ ref('stg_1001mots_app__sources') }}
),

-- la definition d'une inscription vit dans fact.inscriptions_sources
inscriptions_toutes as (
    select * from {{ ref('inscriptions_sources') }}
),

-- les inscriptions connues a chaque date de reference
inscriptions as (
    select r.date_reference, i.*
    from reference as r
    inner join inscriptions_toutes as i
        on i.date_inscription <= r.date_reference
),

activite as (
    select
        date_reference,
        source_id,
        min(date_inscription)                                               as date_premiere_inscription,
        max(date_inscription)                                               as date_derniere_inscription,
        count(*)                                                            as nb_inscriptions_total,
        count(distinct iff(date_inscription > dateadd(day, -365, date_reference),
                           date_inscription, null))                         as nb_jours_actifs_365j,
        count_if(date_inscription > dateadd(day, -365, date_reference))     as nb_inscriptions_365j,
        count_if(date_inscription > dateadd(day, -90, date_reference))      as nb_inscriptions_90j,
        count_if(date_inscription >  dateadd(day, -455, date_reference)
             and date_inscription <= dateadd(day, -365, date_reference))    as nb_inscriptions_90j_n1,
        count_if(date_inscription > dateadd(day, -180, date_reference))     as nb_inscriptions_180j,
        count_if(date_inscription >  dateadd(day, -545, date_reference)
             and date_inscription <= dateadd(day, -365, date_reference))    as nb_inscriptions_180j_n1
    from inscriptions
    group by date_reference, source_id
),

-- Les habitudes de la source, pour juger son silence actuel au regard de son
-- passe : un silence plus long que tout ce qu'elle a jamais fait, ou une
-- periode ou elle inscrivait l'an dernier, est plus parlant qu'un seuil.
jours_inscription as (
    select distinct source_id, date_inscription
    from inscriptions_toutes
),

ecarts as (
    select
        source_id,
        lead(date_inscription) over (partition by source_id order by date_inscription) as date_suivante,
        datediff(day, date_inscription, date_suivante) as ecart_jours
    from jours_inscription
),

-- le silence en cours est exclu (pas d'inscription suivante connue a la date
-- de reference) : on le compare a ce plus long silence passe, il ne doit pas
-- en faire partie
plus_long_silence as (
    select r.date_reference, e.source_id, max(e.ecart_jours) as plus_long_silence_passe_jours
    from reference as r
    inner join ecarts as e
        on e.date_suivante <= r.date_reference
    group by r.date_reference, e.source_id
),

-- les trois mois de l'annee ou la source inscrit le plus, tout historique
mois_forts as (
    select
        date_reference,
        source_id,
        listagg(mois, ', ') within group (order by nb desc, num_mois) as mois_les_plus_actifs
    from (
        select
            date_reference,
            source_id,
            month(date_inscription)                     as num_mois,
            decode(month(date_inscription), 1, 'janv', 2, 'fevr', 3, 'mars', 4, 'avr',
                   5, 'mai', 6, 'juin', 7, 'juil', 8, 'aout', 9, 'sept', 10, 'oct',
                   11, 'nov', 12, 'dec')                as mois,
            count(*)                                    as nb,
            row_number() over (partition by date_reference, source_id
                               order by count(*) desc, month(date_inscription)) as rang
        from inscriptions
        group by date_reference, source_id, month(date_inscription), mois
    )
    where rang <= 3
    group by date_reference, source_id
),

-- l'an dernier, sur la periode calendaire du silence en cours : si la source
-- inscrivait a cette epoque, le silence n'est pas saisonnier
meme_periode_n1 as (
    select
        a.date_reference,
        a.source_id,
        count(i.child_id) as nb_inscriptions_meme_periode_n1
    from activite as a
    left join inscriptions_toutes as i
        on i.source_id = a.source_id
        and i.date_inscription >  dateadd(day, -365, a.date_derniere_inscription)
        and i.date_inscription <= dateadd(day, -365, a.date_reference)
    group by a.date_reference, a.source_id
),

-- un email par ligne, rang 1 = le pro qui a inscrit le plus recemment
emails as (
    select
        date_reference,
        source_id,
        professional_email,
        max(date_inscription) as date_derniere_inscription_pro,
        count(*)              as nb_inscriptions_pro
    from inscriptions
    where professional_email is not null
    group by date_reference, source_id, professional_email
),

contacts as (
    select
        date_reference,
        source_id,
        count(*) as nb_contacts,
        listagg(professional_email, ', ')
            within group (order by date_derniere_inscription_pro desc) as emails_contacts,
        max_by(professional_email, date_derniere_inscription_pro)      as email_contact_principal
    from emails
    group by date_reference, source_id
),

mesures as (
    select
        r.date_reference,
        sp.source_id,
        sp.source_name,
        sp.channel,
        sp.departement,
        sp.project_code,
        sp.project_label,
        sp.is_archived,
        s.date_created as date_creation_source,
        a.date_premiere_inscription,
        a.date_derniere_inscription,
        coalesce(a.nb_inscriptions_total, 0)   as nb_inscriptions_total,
        coalesce(a.nb_jours_actifs_365j, 0)    as nb_jours_actifs_365j,
        coalesce(a.nb_inscriptions_365j, 0)    as nb_inscriptions_365j,
        coalesce(a.nb_inscriptions_90j, 0)     as nb_inscriptions_90j,
        coalesce(a.nb_inscriptions_90j_n1, 0)  as nb_inscriptions_90j_n1,
        coalesce(a.nb_inscriptions_180j, 0)    as nb_inscriptions_180j,
        coalesce(a.nb_inscriptions_180j_n1, 0) as nb_inscriptions_180j_n1,
        datediff(day, a.date_derniere_inscription, r.date_reference) as jours_sans_inscription,
        a.nb_inscriptions_total / nullif(datediff(month, a.date_premiere_inscription, r.date_reference) + 1, 0)
            as nb_inscriptions_par_mois_historique,
        pls.plus_long_silence_passe_jours,
        mf.mois_les_plus_actifs,
        mp.nb_inscriptions_meme_periode_n1,
        -- intervalle habituel entre deux jours d'inscription, null si trop peu
        -- de points pour en avoir un
        iff(a.nb_jours_actifs_365j >= 4, round(365 / a.nb_jours_actifs_365j), null)
            as intervalle_habituel_jours,
        iff(a.nb_jours_actifs_365j >= 4, greatest(30, ceil(3 * 365 / a.nb_jours_actifs_365j)), null)
            as seuil_silence_jours,
        datediff(day, s.date_created, r.date_reference) as anciennete_source_jours,
        coalesce(c.nb_contacts, 0) as nb_contacts,
        c.email_contact_principal,
        c.emails_contacts
    from reference as r
    cross join source_project as sp
    inner join sources as s
        on s.source_id = sp.source_id
    left join activite as a
        on a.source_id = sp.source_id and a.date_reference = r.date_reference
    left join contacts as c
        on c.source_id = sp.source_id and c.date_reference = r.date_reference
    left join plus_long_silence as pls
        on pls.source_id = sp.source_id and pls.date_reference = r.date_reference
    left join mois_forts as mf
        on mf.source_id = sp.source_id and mf.date_reference = r.date_reference
    left join meme_periode_n1 as mp
        on mp.source_id = sp.source_id and mp.date_reference = r.date_reference
    where sp.project_code not in ('TEST', 'BAO')
)

select
    *,
    case
        when is_archived                                           then 'archivee'
        when date_derniere_inscription is null
         and anciennete_source_jours >= 60                         then 'jamais_demarree'
        when date_derniere_inscription is null                     then 'nouvelle'
        when jours_sans_inscription >= 365                         then 'dormante'
        when jours_sans_inscription >= seuil_silence_jours         then 'inactive'
        when nb_inscriptions_180j_n1 >= 10
         and nb_inscriptions_180j < 0.4 * nb_inscriptions_180j_n1  then 'en_baisse'
        when nb_inscriptions_90j_n1 >= 10
         and nb_inscriptions_90j < 0.4 * nb_inscriptions_90j_n1    then 'en_baisse'
        when nb_jours_actifs_365j < 4                              then 'occasionnelle'
        else 'active'
    end as statut,
    -- le statut tel qu'on le lit : ce qui se passe cote inscriptions, sans
    -- jargon (demande du 2026-11-03). Le code reste la cle des regles.
    decode(statut,
        'archivee',        'Archivée',
        'jamais_demarree', 'N''a jamais inscrit',
        'nouvelle',        'Nouvelle, pas encore d''inscription',
        'dormante',        'N''inscrit plus depuis plus d''un an',
        'inactive',        'N''inscrit plus',
        'en_baisse',       'Inscrit moins qu''avant',
        'occasionnelle',   'Inscrit rarement',
        'active',          'Inscrit normalement') as statut_libelle,
    -- date a laquelle la source a franchi son seuil de silence : c'est elle qui
    -- permet a l'alerte de ne signaler chaque source qu'une fois. Approchee, car
    -- le seuil est recalcule chaque jour sur l'annee glissante.
    iff(jours_sans_inscription >= seuil_silence_jours and jours_sans_inscription < 365,
        dateadd(day, seuil_silence_jours, date_derniere_inscription), null)
        as date_bascule_inactive
from mesures
{% endmacro %}

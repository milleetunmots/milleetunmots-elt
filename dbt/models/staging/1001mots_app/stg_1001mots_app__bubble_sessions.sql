{{ config(materialized='view') }}

-- Les sessions de l'appli video (Bubble) : une ligne par contenu ouvert par
-- une famille. C'est la seule trace d'un interet reel pour un lien envoye --
-- une video lancee demande un geste, la ou une « ouverture de lien » peut
-- n'etre que l'apercu charge par la messagerie (voir fact.messages_envoyes).
--
-- Le lien de la session porte ce qu'il faut pour la rattacher :
--   nom=rec...            l'identifiant Airtable du contenu, le meme que dans
--                         l'adresse de la video cote application (media.url) ;
--   child_support_id=...  la famille, ajoute par l'application au moment de la
--                         redirection.
-- video_percentage est vide tant que la video n'a pas ete lancee.
--
-- Import nocturne ; created_date est une date sans heure, l'heure est dans
-- derniere_ouverture (convertie ici en heure de Paris).
-- Vue, pour les memes raisons que stg_1001mots_app__text_messages.

with source as (
    select *
    from {{ source('mots_app', 'bubble_sessions') }}
)

select
    id::string                                                              as bubble_session_id,
    bubble_id::string                                                       as bubble_id,
    regexp_substr(lien, 'child_support_id=([0-9]+)', 1, 1, 'e')::string     as family_id,
    regexp_substr(lien, 'nom=(rec[A-Za-z0-9]+)', 1, 1, 'e')::string         as video_app_content_id,
    lien::string                                                            as link,
    to_date(created_date)                                                   as date_created,
    convert_timezone('Europe/Paris', derniere_ouverture)::timestamp_ntz     as last_opened_at,
    pourcentage_video::integer                                              as video_percentage,
    video_id::string                                                        as video_id,
    content_id::string                                                      as content_id,
    module_session_id::string                                               as module_session_id,
    avis_video::string                                                      as avis_video,
    avis_contenu::string                                                    as avis_contenu
from source

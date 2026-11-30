import logging
from collections import deque
from collections.abc import Generator

from indexer.helpers.db import postgres_pool, server_side_cursor
from indexer.helpers.solr import submit_to_solr
from indexer.helpers.utilities import parallelise
from indexer.records.holding import HoldingIndexDocument, create_holding_index_document

log = logging.getLogger("muscat_indexer")


def _get_holdings_groups(cfg: dict) -> Generator[dict]:
    dbname = "public"

    id_where_clause: str = ""
    if "id" in cfg:
        id_where_clause = f"AND holdings.id = {cfg['id']}"

    # The published / unpublished state is ignored for holding records, so we just take any and all holding records.
    sql = f"""SELECT holdings.id AS id, holdings.source_id AS source_id, holdings.marc_source AS marc_source,
                holdings.created_at AS created, holdings.updated_at AS updated,
                sources.std_title AS source_title, sources.composer AS creator_name,
                 sources.record_type as record_type, sources.marc_source AS source_record_marc,
                 (SELECT jsonb_agg(DISTINCT CONCAT('person_', p.id))
                     FROM {dbname}.people AS p
                     JOIN {dbname}.sources_to_people AS sp ON sp.person_id = p.id
                     WHERE sp.source_id = sources.id
                 ) AS source_people_ids,
                (SELECT comp.marc_source FROM sources AS comp WHERE holdings.collection_id = comp.id) AS comp_marc,
                (SELECT inst.marc_source
                    FROM institutions AS inst
                    WHERE holdings.lib_siglum = inst.siglum
                ) AS institution_record_marc,
                (SELECT jsonb_agg(DISTINCT
                             jsonb_build_object('institution_id', CONCAT('institution_', reli.id),
                                         'siglum', reli.siglum,
                                         'name', reli.corporate_name,
                                         'place', reli.place,
                                         'relator', rela.relator_code))
                    FROM {dbname}.holdings_to_institutions AS rela
                    LEFT JOIN {dbname}.institutions AS reli ON reli.id = rela.institution_id
                    WHERE rela.holding_id = holdings.id AND rela.marc_tag = '710'
                ) AS related_institutions,
                (SELECT jsonb_agg(DISTINCT
                                jsonb_build_object('id', pub.id,
                                     'author', pub.author,
                                     'title', pub.title,
                                     'journal', pub.journal,
                                     'date', pub.date,
                                     'place', pub.place,
                                     'short_name', pub.short_name,
                                     'marc_source', pub.marc_source))
                             FROM {dbname}.holdings_to_publications hpt
                             LEFT JOIN {dbname}.publications pub ON hpt.publication_id = pub.id
                             WHERE hpt.holding_id = holdings.id
                ) AS publication_entries,
                (SELECT jsonb_agg(DISTINCT CONCAT('dobject_', dol.digital_object_id))
                    FROM {dbname}.digital_object_links AS dol
                    WHERE dol.object_link_type = 'Holding' AND dol.object_link_id = holdings.id
                ) AS digital_objects
                FROM {dbname}.holdings AS holdings
                LEFT JOIN {dbname}.sources AS sources ON holdings.source_id = sources.id
                WHERE sources.marc_source IS NOT NULL AND sources.wf_stage = 1 {id_where_clause}
                ORDER BY holdings.id;"""  # noqa: S608
    with (
        postgres_pool.connection() as conn,
        server_side_cursor(conn, "holdings") as curs,
    ):
        curs.execute(sql)
        while rows := curs.fetchmany(cfg["postgres"]["resultsize"]):
            yield rows


def index_holdings(cfg: dict) -> bool:
    holdings_groups = _get_holdings_groups(cfg)
    parallelise(holdings_groups, index_holdings_groups, cfg)

    return True


def index_holdings_groups(holdings: list, cfg: dict) -> bool:
    log.info("Indexing Holdings")
    records_to_index: deque = deque()

    for record in holdings:
        doc: HoldingIndexDocument = create_holding_index_document(record, cfg)
        records_to_index.append(doc)

    check: bool = True if cfg["dry"] else submit_to_solr(list(records_to_index), cfg)

    if not check:
        log.error("There was an error submitting holdings to Solr")

    return check

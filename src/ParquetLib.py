import pandas as pd
import AppUtils as au
from Timer import Timer
import pyarrow.parquet as pq
import pyarrow.lib as pl
import GraphUtils as gu
import logging
import Units as u
from pathlib import Path
import re
import urllib.parse as up
import json
import pyarrow as pa

logger = logging.getLogger(__name__)

EVENT_DS = 'events'
TIMESERIES_DS = 'timeseries'
GC_DS = 'gascomposition'
METADATA_DS = 'metadata'
SUMMARY_DS = 'SummaryLegacy'

SUMMARY_STATE_DS = 'summaryState'
SUMMARY_FLUIDFLOW_DS = 'summaryFluidFlow'
SUMMARY_FLUIDFLOWROLLUP_DS = 'summaryFluidFlowRollup'
SUMMARY_EMITTER_DS = 'summaryEmitter'
SUMMARY_EMISSION_DS = 'summaryEmission'
SECONDSINHOUR = 3600
US_TO_PER_METRIC_TON = 1.10231
US_TO_PER_HOUR_TO_KG_PER_HOUR = 0.1035

def toBaseParquetFullConfig(config, df, dsName, partition_cols=['site', 'mcRun'], basename=None,
                             existing_data_behavior='delete_matching'):
    # ── Skip any empty write ──────────────────────
    if df is None or df.empty:
        site_hint = None
        if df is not None and 'site' in df.columns and df['site'].nunique() == 1:
            site_hint = df['site'].iloc[0]
        msg = f"Skip {dsName}: empty DataFrame"
        if site_hint:
            msg += f" (site = {site_hint})"
        logger.info(msg)
        return

    if basename is None:
        basename_template = f"{dsName}-{{i}}.parquet"
    else:
        basename_template = f"{basename}-{{i}}.parquet"

    pqBase = config[dsName]
    au.ensureDirectory(pqBase)
    df.to_parquet(pqBase, partition_cols=partition_cols,
                  basename_template=basename_template,
                  # delete_matching clears all existing files in matching partitions before writing,
                  # ensuring repeated calls overwrite rather than accumulate files. This is the
                  # default for every caller except deliberate multi-write-per-partition streaming
                  # (each MC run's PDF cache slice written as its own file) -- that caller passes
                  # existing_data_behavior='overwrite_or_ignore' explicitly, safe because every run
                  # writes into a fresh, timestamped output directory: repeated writes into one
                  # partition only ever happen within one run's own execution (the intended
                  # accumulation case), never across separate runs' leftover files.
                  existing_data_behavior=existing_data_behavior,
                  engine='auto',
                  index=False
                  )

# clean up the equipment type field as per Matlab postprocessing code.
# for metadata entries of implCategory==MajorEquipment, replace the equipmentType field
#      with the contents of the model category

def cleanupEquipmentType(metadata):
    majorEquipmentDF = metadata[metadata['implCategory'] == 'MajorEquipment']
    majorEquipmentDF = majorEquipmentDF.assign(METype=majorEquipmentDF['modelCategory'])
    metadata = metadata.merge(majorEquipmentDF[['facilityID', 'unitID', 'METype']], on=['facilityID', 'unitID'], how='left')
    return metadata

def dumpSummary(df, config, tagName):
    outFile = config[tagName]
    df.to_csv(outFile, index=False)

def toParquet(config):
    with Timer("Read event log") as t0:
        eventDF, tsTable, gascomp, metadata = au.readCoreTables(config)
        t0.setCount(len(eventDF))

    metadata = metadata.assign(mcRun=config['MCIteration'])
    metadata = cleanupEquipmentType(metadata)

    with Timer("Coalesce") as t0:
        coalescedEventDF, eventListDF = gu.coalescePseudoEvents(eventDF)

    summaryDF = gu.createSummaryDF(eventDF)

    with Timer("Write") as t0:
        toBaseParquetFullConfig(config, coalescedEventDF, 'parquetEventDS')
        toBaseParquetFullConfig(config, eventListDF,      'parquetEventListDS')
        toBaseParquetFullConfig(config, tsTable,          'parquetTimeseriesDS')
        toBaseParquetFullConfig(config, gascomp,          'parquetGasCompositionDS')
        toBaseParquetFullConfig(config, metadata,         'parquetMetadataDS')
        toBaseParquetFullConfig(config, summaryDF,        'parquetSummaryDS')



def toFilter(varName, var):
    if var is not None:
        if isinstance(var, list):
            return [(varName, 'in', var)]
        else:
            return [(varName, '==', var)]
    return []


def baseReadParquet(config, dsName, mcRun=None, species=None, sort_by=None, additionalFilters=None):
    if additionalFilters is not None:
        filter = additionalFilters
    else:
        filter = []
    filter.extend(toFilter('mcRun', mcRun))
    filter.extend(toFilter('species', species))
    if filter:
        filter = {'filters': filter}
    else:
        filter = {}

    pqBase = au.expandFilename(config['parquetBaseTemplate'], {**config, 'dataset': dsName})
    try:
        pqTable = pq.read_table(pqBase,
                                **filter)
        if sort_by:
            pqTable = pqTable.sort_by(sort_by)

        pqDF = pqTable.to_pandas()
    except Exception as e:
        i = 10

    return pqDF

def _extendDSName(ds, site, mcRun):
    if site is None:
        if mcRun is None:
            return ds
        else:
            raise ValueError(f"Parquet dataset: {ds} must specify site filter if mcRun is set as a filter ({mcRun})")
    else:
        dsPath = Path(ds)
        if mcRun is None:
            return dsPath / f'site={site}'
        else:
            return dsPath / f'site={site}/mcRun={mcRun}'

def baseReadParquetFullConfig(config, dsName, site=None, mcRun=None, species=None, sort_by=None, additionalFilters=None):
    if additionalFilters is not None:
        filter = additionalFilters
    else:
        filter = []

    expSite = up.quote(site) if site else None  # pandas to_parquet urlencodes filter strings
    # filter.extend(toFilter('site', expSite))   # don't include filters for site / mcrun.  Instead, they are directly used to get the parquet file path in _extendDSName below
    # filter.extend(toFilter('mcRun', mcRun))
    filter.extend(toFilter('species', species))
    if filter:
        filter = {'filters': filter}
    else:
        filter = {}

    pqBase = config[dsName]
    pqBase = _extendDSName(pqBase, expSite, mcRun)
    try:
        pqTable = pq.read_table(pqBase,
                                **filter)
    except FileNotFoundError as e:
        return e

    pqDF = pqTable.to_pandas()

    # Sort in pandas rather than pyarrow: Table.sort_by calls take(), which
    # concatenates each column's chunks into a single buffer. For regular
    # Arrow string columns the offset buffer is i32 (~2 GiB cap), so a
    # cross-MC read of a large site (e.g. ~70 mechanistic pneumatics x
    # 50+ MCs of EMISSION events) hits ArrowInvalid: offset overflow
    # while concatenating arrays (issue #92). Pandas object dtype has no
    # such cap.
    if sort_by:
        sort_cols  = [c for c, _ in sort_by]
        ascendings = [direction == 'ascending' for _, direction in sort_by]
        pqDF = pqDF.sort_values(sort_cols, ascending=ascendings, kind='stable',
                                ignore_index=True)

    if site is not None:
        pqDF = pqDF.assign(site=site)
    if mcRun is not None:
        pqDF = pqDF.assign(mcRun=mcRun)


    return pqDF

def readParquetRawEvents(config, site=None, mcRun=None, additionalFilters=None):
    # return baseReadParquet(config, EVENT_DS,
    #                        mcRun=mcRun,
    #                        sort_by=[('timestamp', 'ascending'), ('eventID', 'ascending')],
    #                        additionalFilters=additionalFilters
    #                        )
    return baseReadParquetFullConfig(config, 'parquetEventDS',
                                     site=site,
                                     mcRun=mcRun,
                                     sort_by=[('timestamp', 'ascending'), ('eventID', 'ascending')],
                                     additionalFilters=additionalFilters
                                     )

def readParquetTimeseries(config, site=None, mcRun=None):
    return baseReadParquetFullConfig(config, 'parquetTimeseriesDS', site=site, mcRun=mcRun)

def readParquetGasComposition(config, site=None, mcRun=None, species=None):
    return baseReadParquetFullConfig(config, 'parquetGasCompositionDS', site=site, mcRun=mcRun, species=species)

def readParquetMetadata(config, site=None, mcRun=None, additionalMDFilters=None):
    return baseReadParquetFullConfig(config, 'parquetMetadataDS', site=site, mcRun=mcRun, additionalFilters=additionalMDFilters)

def _safeReadParquetSummary(config, dsName, site=None, mcRun=None):
    try:
        return baseReadParquetFullConfig(config, 'parquetSummaryDS', site=site, mcRun=mcRun)
    except pl.ArrowNotImplementedError:
        logger.warning(f"Got ArrowNotImplementedError, {dsName=}, {site=}, {mcRun=}")
    pqBase = config[dsName]
    pqPath = Path(pqBase)
    parquet_files = list(pqPath.rglob("*.parquet"))
    if not parquet_files:
        raise FileNotFoundError(str(pqPath))

    frames = []
    for fp in parquet_files:
        try:
            table = pq.read_table(fp)  # each individual file has a valid schema
            frames.append(table.to_pandas())  # convert here to sidestep Arrow merging
        except Exception as e:
            logging.warning(f"fp: {str(fp)}, exception: {e}")

    df = pd.concat(frames, ignore_index=True, sort=False)
    return df[['eventID', 'timestamp', 'command', 'mcRun']]

def readParquetSummary(config, site=None, mcRun=None):
    # return baseReadParquetFullConfig(config, 'parquetSummaryDS', site=site, mcRun=mcRun)
    return _safeReadParquetSummary(config, 'parquetSummaryDS', site=site, mcRun=mcRun)

def readParquetEvents(config, site=None, mcRun=None, mergeGC=False, species=None, additionalEventFilters=[('command', '=', 'EMISSION')]):
    eventDF = readParquetRawEvents(config, site=site, mcRun=mcRun, additionalFilters=additionalEventFilters)
    # baseReadParquetFullConfig returns the caught FileNotFoundError itself (not raised, not
    # an empty DataFrame) when the requested site/mcRun partition doesn't exist on disk --
    # calling .empty on that would crash with AttributeError instead of the graceful "no
    # events" path below. Only reachable when a specific mcRun is requested and that run
    # genuinely recorded zero raw events (no partition ever written for it) -- a site-level
    # (mcRun=None) caller reads a whole directory and never hits this.
    if isinstance(eventDF, Exception) or eventDF.empty:
        logging.warning(f"No emissions recorded for site {site} at MC run {mcRun}")
        return None
    tsDF = readParquetTimeseries(config, site=site, mcRun=mcRun)
    mdDF = readParquetMetadata(config, site=site, mcRun=mcRun)

    retDF = eventDF
    # todo: this conditional is nasty -- rewrite
    if mergeGC:
        gcDF = readParquetGasComposition(config, site=site, mcRun=mcRun, species=species)
        if gcDF is not None:
            emissionMask = eventDF['command'] == 'EMISSION'
            emissionDF = eventDF[emissionMask]
            nonEmissionDF = eventDF[~emissionMask]
            fullEmissionDF = gu.mergeEmissionRecords(emissionDF, tsDF, gcDF)
            retDF = pd.concat([fullEmissionDF, nonEmissionDF]).sort_values('eventID')
    else:
        if tsDF is not None:
            retDF = eventDF.merge(tsDF, how='left', on=['tsKey', 'mcRun', 'site'])

    mdDF['site'] = mdDF['site'].astype('str')
    retDF['site'] = retDF['site'].astype('str')
    retDF = retDF.merge(mdDF, how='left', on=['facilityID', 'unitID', 'emitterID', 'mcRun', 'site'])
    # add psno and operator name in emissions
    operatorInfo = mdDF[mdDF['equipmentType'] == 'MEETFacility'][['facilityID', 'operator', 'psno']].drop_duplicates()
    # newRetDF = retDF.drop(columns=['psno','operator']).merge(operatorInfo, on='facilityID', how='left')
    psno_map = operatorInfo.set_index('facilityID')['psno']
    op_map   = operatorInfo.set_index('facilityID')['operator']
    retDF['psno'] = retDF['psno'].fillna(retDF['facilityID'].map(psno_map))
    retDF['operator'] = retDF['operator'].fillna(retDF['facilityID'].map(op_map))

    return retDF

def coalescePseudoEvents(eventTSDF):
    nonStateEvents = eventTSDF[eventTSDF.command != "STATE_TRANSITION"]
    stateEvents = eventTSDF[eventTSDF.command == "STATE_TRANSITION"]

    # Filter out zero length events
    stateEvents = stateEvents[stateEvents['duration'] > 0]

    listUnitIDs = stateEvents['unitID'].unique()
    coalesceEventTSDF = pd.DataFrame()
    for unit in listUnitIDs:
        filtTable = stateEvents[stateEvents.unitID == unit]
        session = (filtTable.state != filtTable.state.shift()).cumsum()
        unitSummarizedTable = filtTable.groupby(['state', session], as_index=False, sort=False).agg({
                                                                              'eventID': 'unique',
                                                                              'facilityID': 'first',
                                                                              'unitID': 'first',
                                                                              'emitterID': 'first',
                                                                              'mcRun': 'first',
                                                                              'timestamp': 'first',
                                                                              'command': 'first',
                                                                              'event': 'first',
                                                                              'duration': 'sum',
                                                                              'nextTS': lambda x: x.tail(1)
                                                                              })
        unitSummarizedTable = unitSummarizedTable.assign(eventList=unitSummarizedTable['eventID'],
                                                         eventID=unitSummarizedTable['eventID'].apply(lambda x: x[0]))

        coalesceEventTSDF = pd.concat([coalesceEventTSDF, unitSummarizedTable])

    coalesceEventTSDF = pd.concat([coalesceEventTSDF, nonStateEvents])
    # todo: Why are we dropping the index??
    coalesceEventTSDF = coalesceEventTSDF.sort_values(['eventID', 'timestamp']).reset_index()

    columnOrder = list(eventTSDF.columns)
    columnOrder.append('eventList')
    ret = coalesceEventTSDF[columnOrder]
    return ret


def getParquetMetadata(parquetDir):
    PARQUET_RE = re.compile(r'events\/site=(?P<site>.*)\/mcRun=(?P<mcRun>.*)')

    fakeConfig = {
        "parquetEventDS":                       f"{parquetDir}/events",
        "parquetTimeseriesDS":                  f"{parquetDir}/timeseries",
        "parquetGasCompositionDS":              f"{parquetDir}/gascomposition",
        "parquetMetadataDS":                    f"{parquetDir}/metadata",
        "parquetSummaryDS":                     f"{parquetDir}/SummaryLegacy",
        "parquetEventListDS":                   f"{parquetDir}/eventList",
        "parquetFilteredEventSummaryDS":        f"{parquetDir}/filteredEventSummary",
        "parquetSiteInstantaneousEmissionsDS":  f"{parquetDir}/siteInstantaneousEmissions",
        "parquetSiteEmissionsByEquipmentDS":    f"{parquetDir}/siteEmissionsByEquipment",
        "parquetSiteEmissionsByCategoryDS":     f"{parquetDir}/siteEmissionsByCategory",

    }

    pqBasePath = Path(parquetDir)
    matchList = []
    for singleFile in pqBasePath.glob('events/site=*/mcRun=*'):
        pqDSName = singleFile.relative_to(pqBasePath).as_posix()
        match = re.match(PARQUET_RE, pqDSName)
        matchDict = match.groupdict()
        matchList.append(matchDict)
    pqMetadataDF = pd.DataFrame(matchList)
    pqMetadataDF = pqMetadataDF.assign(mcRun=pqMetadataDF['mcRun'].astype(int))
    return pqMetadataDF, fakeConfig
"""Settings for the upload script."""

# Downloaded files are grouped beneath this directory by metadata type, such as
# documents/FAA/AC/. Relative paths are resolved from the project root.
JSONS_FOLDER = "Jsons"
INPUT_FOLDER = "Input"
TXT_FOLDER = "InputTXT"
OUTPUT_VECTORS = "Output_Vectors"

# Extracting Text
# XLSX_PAGE_SIZE - how many rows are considered one page
XLSX_PAGE_SIZE = 1

# Chunking and Embedding
# CHUNK_BY can be "Chunks" or "Pages"
# CHUNK_SIZE - if "Chunks", chunk by this many characters.
# OVERLAP_SIZE - if "Chunks", overlap by this many characters
CHUNK_BY = "Chunks"
CHUNK_SIZE = 2000
OVERLAP_SIZE = 250
MAX_CHUNKS_PER_FILE = 600

# Enable or disable each DRS document type independently.
# Set a value to False to skip its API request and output file.
DOCUMENT_TYPES = {
    "8900.1_EDITORIAL_CORRECTIONS": True,
    "8900.1_SUMMARY_OF_CHANGES": True,
    "AB": True,
    "AC": True,
    "ACCEPTED_CONSENSUS_STANDARDS": True,
    "ADFRAWD": True,
    "ADFREAD": True,
    "ADNPRM": True,
    "AFS_FFS_UPDATEPUB": True,
    "AFS_FOCUS_TEAMS": True,
    "AIRCRAFT_MASTER_SCHEDULE": True,
    "AIRCRAFT_STANDARDIZED_CURRICULUM": True,
    "AIR_POLICY": True,
    "ALERTS": True,
    "AVP_POLICY": True,
    "BULLETINS": True,
    "CAM": True,
    "CANIC": True,
    "CAR": True,
    "CFRFRSFAR": True,
    "CIVIL_PENALTY_APPEALS": True,
    "ELOS": True,
    "ENVIRONMENTAL_SUPPORTING_DOCUMENTS": True,
    "EXEMPTIONS": True,
    "FAR": True,
    "FOEB": True,
    "FSB_REPORTS": True,
    "INFO": True,
    "LAUNCH_SITE_OPERATOR_LICENSES": True,
    "LAUNCH_VEHICLE_OPERATOR_LICENSES": True,
    "LEGAL_INTERPRETATIONS": True,
    "MMEL": True,
    "MMEL_POLICY_LETTERS": True,
    "NORSEE": True,
    "NOTICES": True,
    "NPRM": True,
    "OPSS_GUIDANCE": True,
    "ORDERS": True,
    "ORDER_8300.10": True,
    "ORDER_8400.10": True,
    "ORDER_8700.1": True,
    "ORDER_8740.1": True,
    "ORDER_8900.1": True,
    "OSR": True,
    "OSWG": True,
    "OTHER_AWARDS_INFORMATION_GUIDES": True,
    "OTHER_EFB_CHECKLISTS": True,
    "OTHER_EFB_RESEARCH_REPORTS": True,
    "OTHER_FAA_90_DAY_SAFETY_REVIEW": True,
    "OTHER_INFORMATION_GUIDES": True,
    "OTHER_INTERNATIONAL_PUBLICATIONS": True,
    "OTHER_JOB_AIDS": True,
    "OTHER_PS_FEDERAL_AVIATION_ACTS": True,
    "OTHER_RCCB": True,
    "PART_129_OPSPEC_JA": True,
    "PERMITS": True,
    "PILOT_QUALIFICATION_CURRICULUM": True,
    "POLICY": True,
    "SAFETY_ELEMENT_APPROVALS": True,
    "SAFO": True,
    "SAIB": True,
    "SAS_AXH_DCT": True,
    "SAS_DCT": True,
    "SCFINAL": True,
    "SCPROPOSED": True,
    "SFAR": True,
    "STC": True,
    "STCRELIEFAPPLETTER": True,
    "TCDSMODEL": True,
    "TSO": True,
    "TSOI": True,
    "UNAPPROVED_PARTS_NOTIFICATIONS": True,
}

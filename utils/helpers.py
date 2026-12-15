def clean_record_fields(record, endpoint):
    """Fill out missing expected fields; Filters out unwanted fields"""
    missing_record_fields = [field for field in endpoint.fields if field not in record.keys()]
    for field in missing_record_fields:
        record[field] = None
    return {k: v for k, v in record.items() if k in endpoint.fields}

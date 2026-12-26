"""Multilingual browser captures with overlapping table and section content."""


def mixed_catalog_documents():
    docs = []
    for k in range(3):
        rows = [{'title': f'機種{k}-{i}', 'detail': f'用紙{i} ' + '印刷適性とコストの比較。' * 18} for i in range(15)]
        table = '型番\t用途\n' + '\n'.join(r['title'] + '\t' + r['detail'] for r in rows)
        url = f'https://example.test/catalog/{k}'
        doc = {'url': url, 'document_title': '一覧', 'atomic_text_capture': True,
               'text': table * 10, 'text_length': len(table) * 10, 'truncated': True, 'section_records': rows,
               'primary_heading': '概要' + '機種' * 37,
               'links': [{'url': url + f'/item{i}', 'text': f'販売店の情報{i}'} for i in range(10)],
               'structured_metadata': [{'label': 'Name', 'value': '機種の比較' * 12}]}
        if k < 2:
            doc.update(table_text=table, table_headers=[{'offset': 0, 'columns': ['型番', '用途']}])
        docs.append(doc)
    return docs

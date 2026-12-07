"""AlphaEngine v1 byte contract; identical vendored copy in Articles consumer."""
import copy,hashlib,json
MARKER='ALPHAENGINE_NEWSLETTER_V1 '

def text(block):
 return ''.join(r.get('text',{}).get('content',r.get('plain_text','')) for r in block[block['type']].get('rich_text',[]))

def document(meta,blocks):
 body=[]
 for b in blocks:
  kind=b['type']
  if kind=='image':body.append('![]('+b[kind]['external']['url']+')');continue
  if kind not in ('paragraph','heading_1','heading_2','heading_3','bulleted_list_item'):raise ValueError('ae_unsupported_block')
  prefix='#'*int(kind[-1])+' ' if kind.startswith('heading_') else '- ' if kind=='bulleted_list_item' else ''
  body.append(prefix+text(b))
 # JSON scalar/array values are valid YAML; stable bytes across dependency versions.
 fm=meta['frontmatter'];head='---\n'+''.join(f'{k}: {json.dumps(v,ensure_ascii=False)}\n' for k,v in fm.items())+'---\n\n'
 return head+'# '+meta['title']+'\n\n'+'\n\n'.join(body)+'\n'

def consume(blocks):
 markers=[(i,text(b)) for i,b in enumerate(blocks) if b['type']=='paragraph' and text(b).startswith(MARKER)]
 if not markers:return None
 if len(markers)!=1 or markers[0][0]!=len(blocks)-1:raise ValueError('ae_completion_marker_invalid')
 meta=json.loads(markers[0][1][len(MARKER):]);content=document(meta,blocks[:-1])
 if hashlib.sha256(content.encode()).hexdigest()!=meta['sha256']:
  # Notion removes lone U+200B text spans. Recover only through the original
  # whole-document SHA: visible text loss or a missing block still fails.
  recovered=copy.deepcopy(blocks[:-1])
  for b in recovered:
   if b['type']=='paragraph' and not text(b):
    b['paragraph']['rich_text']=[{'type':'text','text':{'content':'\u200b'}}]
  candidate=document(meta,recovered)
  if hashlib.sha256(candidate.encode()).hexdigest()!=meta['sha256']:raise ValueError('ae_canonical_content_sha_mismatch')
  content=candidate
 return meta,content

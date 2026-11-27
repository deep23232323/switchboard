import { useEffect, useRef, useState } from 'react';

type Workspace = { id: string; role: string };
type Conversation = { _id: string; workspace: string; contact: string; assignee: string | null; state: string; lastActivityAt: string };
type Message = { id: string; direction: 'inbound' | 'outbound'; text: string; status?: string; at: string };

export function App() {
  const [me, setMe] = useState<{ sub: string; workspaces: Workspace[] } | null>(null);
  const [workspace, setWorkspace] = useState('');
  const [items, setItems] = useState<Conversation[]>([]);
  const [nextCursor, setNextCursor] = useState<string | null>(null);
  const [selected, setSelected] = useState<string>('');
  const [messages, setMessages] = useState<Message[]>([]);
  const [text, setText] = useState('');
  const [connection, setConnection] = useState('disconnected');
  const lastSeq = useRef(0);

  useEffect(() => {
    fetch('/api/me').then((r) => r.ok ? r.json() : null).then((value) => {
      if (value) {
        setMe(value);
        setWorkspace(value.workspaces[0]?.id ?? '');
      }
    });
  }, []);

  useEffect(() => {
    if (!workspace) return;
    setItems([]);
    setNextCursor(null);
    loadMore(true);
  }, [workspace]);

  async function loadMore(reset = false) {
    if (!workspace) return;
    const cursor = reset ? '' : (nextCursor ? `&cursor=${encodeURIComponent(nextCursor)}` : '');
    const res = await fetch(`/api/conversations?workspace=${encodeURIComponent(workspace)}&limit=30${cursor}`);
    if (!res.ok) return;
    const data = await res.json();
    setItems((old) => reset ? data.items : [...old, ...data.items]);
    setNextCursor(data.nextCursor);
  }

  useEffect(() => {
    if (!workspace || !selected) return;
    fetch(`/api/conversations/${encodeURIComponent(selected)}/messages?workspace=${encodeURIComponent(workspace)}`)
      .then((r) => r.json()).then((data) => setMessages(data.messages ?? []));
  }, [workspace, selected]);

  useEffect(() => {
    if (!workspace) return;
    let socket: WebSocket | undefined;
    let retry = 500;
    let stopped = false;
    function connect() {
      setConnection('reconnecting');
      const protocol = location.protocol === 'https:' ? 'wss:' : 'ws:';
      socket = new WebSocket(`${protocol}//${location.host}/ws?workspace=${encodeURIComponent(workspace)}&after=${lastSeq.current}`);
      socket.onopen = () => { setConnection('live'); retry = 500; };
      socket.onmessage = (event) => {
        const frame = JSON.parse(event.data);
        if (!Number.isInteger(frame.seq) || frame.seq <= lastSeq.current) return;
        lastSeq.current = frame.seq;
        if (frame.contact === selected) {
          if (frame.type === 'message.inbound') {
            setMessages((old) => [...old, { id: frame.message_id, direction: 'inbound', text: '', at: new Date().toISOString() }]);
          } else if (frame.type === 'message.status') {
            setMessages((old) => old.map((item) => item.id === frame.client_ref ? { ...item, status: frame.status } : item));
          }
        }
        setItems((old) => {
          const index = old.findIndex((item) => item.contact === frame.contact);
          if (index === -1) return old;
          const updated = [...old];
          updated[index] = { ...updated[index], assignee: frame.assignee ?? updated[index].assignee, state: frame.state ?? updated[index].state };
          return updated;
        });
      };
      socket.onclose = () => {
        setConnection('reconnecting');
        if (!stopped) setTimeout(connect, retry = Math.min(5000, retry * 2));
      };
    }
    connect();
    return () => { stopped = true; socket?.close(); };
  }, [workspace, selected]);

  async function sendReply() {
    if (!selected || !text.trim()) return;
    const body = { text: text.trim(), client_ref: crypto.randomUUID() };
    setText('');
    await fetch(`/api/conversations/${encodeURIComponent(selected)}/reply?workspace=${encodeURIComponent(workspace)}`, {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body),
    });
  }

  async function action(name: 'claim' | 'close' | 'reopen') {
    if (!selected) return;
    const res = await fetch(`/api/conversations/${encodeURIComponent(selected)}/${name}?workspace=${encodeURIComponent(workspace)}`, { method: 'POST' });
    if (res.status === 409) alert('This conversation is already held by another agent.');
  }

  if (!me) {
    return <main style={{ maxWidth: 520, margin: '80px auto', fontFamily: 'system-ui' }}>
      <h1>Switchboard</h1><a href="/auth/login">Sign in</a>
    </main>;
  }

  return (
    <main style={{ display: 'grid', gridTemplateColumns: '320px 1fr', height: '100vh', fontFamily: 'system-ui' }}>
      <aside style={{ borderRight: '1px solid #ddd', padding: 16, overflow: 'auto' }}>
        <div style={{ display: 'flex', justifyContent: 'space-between' }}>
          <strong>{me.sub}</strong><span>{connection}</span>
        </div>
        <select value={workspace} onChange={(e) => setWorkspace(e.target.value)} style={{ width: '100%', margin: '12px 0' }}>
          {me.workspaces.map((item) => <option key={item.id} value={item.id}>{item.id} ({item.role})</option>)}
        </select>
        {items.map((item) => (
          <button key={item._id} onClick={() => setSelected(item.contact)}
            style={{ display: 'block', width: '100%', textAlign: 'left', padding: 10, marginBottom: 6, background: selected === item.contact ? '#e8f1ff' : 'white' }}>
            <div><strong>{item.contact}</strong></div>
            <small>{item.assignee ? `Held by ${item.assignee}` : 'Unassigned'} · {item.state}</small>
          </button>
        ))}
        {nextCursor && <button onClick={() => loadMore()}>Load more</button>}
      </aside>
      <section style={{ display: 'grid', gridTemplateRows: 'auto 1fr auto', minWidth: 0 }}>
        <header style={{ borderBottom: '1px solid #ddd', padding: 12 }}>
          <strong>{selected || 'Select a conversation'}</strong>
          {selected && <>
            <button onClick={() => action('claim')} style={{ marginLeft: 12 }}>Claim</button>
            <button onClick={() => action('close')}>Close</button>
            <button onClick={() => action('reopen')}>Reopen</button>
          </>}
        </header>
        <div style={{ padding: 16, overflow: 'auto' }}>
          {messages.map((message) => (
            <div key={message.id} style={{ margin: '8px 0', textAlign: message.direction === 'outbound' ? 'right' : 'left' }}>
              <span style={{ display: 'inline-block', background: message.direction === 'outbound' ? '#dbeafe' : '#eee', padding: 8, borderRadius: 8 }}>
                {message.text || message.id}
              </span>
              {message.status && <div><small>{message.status}</small></div>}
            </div>
          ))}
        </div>
        <div style={{ borderTop: '1px solid #ddd', padding: 12, display: 'flex', gap: 8 }}>
          <input value={text} onChange={(e) => setText(e.target.value)} style={{ flex: 1 }} placeholder="Write a reply" />
          <button onClick={sendReply} disabled={!selected || !text.trim()}>Send</button>
        </div>
      </section>
    </main>
  );
}

export const api = async (method = "GET", body = null) => {
    const requestOptions = {
        method: method,
        headers: {
            'Content-Type': 'application/json'
        }
    };
    if (body && method !== "GET") {
        requestOptions.body = JSON.stringify(body);
    }
    const res=await fetch(import.meta.env.DEV ? 'http://localhost:3000/query' : '/query', requestOptions);
    return await res.json();
};

import { useEffect, useState } from 'react';
import socketIOClient from 'socket.io-client';
import { Box, CircularProgress } from '@mui/material';
import { PieChartComponent } from '../Components/Charts/PieChartComponent';

const ENDPOINT = import.meta.env.DEV ? "http://localhost:3000" : window.location.origin;

export default function MostUsersTweetsPage() {
    const [dbData, setDbData] = useState(null);

    useEffect(() => {
        const socket = socketIOClient(ENDPOINT, { transports: ['websocket'] });
        socket.on('dbUpdate', payload => setDbData(JSON.parse(payload)));
        return () => socket.disconnect();
    }, []);

    if (!dbData) {
        return <CircularProgress />;
    }

    return (
        <Box sx={{display:"flex",justifyContent:"space-around",p:1}}>
            <PieChartComponent data={dbData} />
        </Box>
    );
}

import { createApp } from 'vue';
import App from './App.vue';
import './styles/p1.css';

const container = document.getElementById('p1-app');
if (container) {
  createApp(App).mount(container);
}

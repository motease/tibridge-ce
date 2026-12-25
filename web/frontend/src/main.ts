// Copyright 2026 TenSafe, Inc.
import { createApp } from 'vue';
import App from './App.vue';
import { installDomTranslator } from './i18n';
import './styles.css';

createApp(App).mount('#app');
installDomTranslator();

